"""GS-17 U2 review workspace: review sets, blinded evidence bundles and the vote merge (T2).

Format and PO decisions: #11 (2026-12-14). GS-10's own code is used as is: ``manifest.read``,
``sampling.draw_sample``, ``protocol.resolve``, ``protocol.agreement_rate``, ``protocol.weighted``.

* **Review sets.** ``calibration_draw`` draws calibration units from a development review frame
  (``close_pairs_review.build_frame``) with a seed that must differ from the holdout seed; the
  record is labelled ``calibration`` everywhere and can never pass as holdout.
  ``load_review_set`` also accepts a GS-10 manifest (``gs10-review-manifest-v1``) for holdout,
  but only if ``manifest.read`` reproduces it, its status is ``ready_for_owner_review`` with a
  draw, and its fingerprint is listed by the PO in ``docs/gs10_approved_manifests.json``.
* **Bundles.** ``build_bundle`` writes the evidence for the drawn units only, for either frame
  kind. GS-07 close-pair units: per member segment, times, contacts, separations, the two observed
  closest-approach fixes and any unknown reasons. GS-06 gap units: per member gap, times,
  duration, the two endpoint positions and their separation, and the peer counts per bin with
  observed and baseline mean peers. Blinded: no stratum, flagged status, detector status, evidence
  label or cluster degree; for gaps also no coverage status, reasons, or threshold-derived
  ``supported_bins`` / ``supported_fraction`` / ``observed_to_baseline``.
  Unit order is a hash of the review fingerprint and unit id, so strata are not grouped.
* **Merge.** ``merge`` checks two reviewers' vote files (and an optional adjudication) against
  the review set and the shown bundle, then calls ``resolve`` per unit with the reason string
  ``"; ".join(sorted(reason_codes))`` followed by ``"; " + note`` when a note is given. Votes are
  never edited or dropped; an unresolved disagreement leaves the result ``needs_adjudication``.

Files built here hold MMSIs and positions: keep them private (git-ignored paths).
"""
from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path

from ghost_ships.validation import manifest as gs10_manifest
from ghost_ships.validation import protocol as gs10
from ghost_ships.validation.sampling import draw_sample

CAL_SCHEMA = "gs17-u2-calibration-v1"
BUNDLE_SCHEMA = "gs17-u2-bundle-v1"
VOTES_SCHEMA = "gs17-u2-votes-v1"
ADJ_SCHEMA = "gs17-u2-adjudication-v1"
MERGE_SCHEMA = "gs17-u2-merge-v1"
LABELS = ("pattern_supported", "pattern_not_supported", "insufficient_evidence")
APPROVED = Path(__file__).resolve().parents[3] / "docs/gs10_approved_manifests.json"
SEGMENT_FIELDS = ("window_start", "window_end", "supported_start", "supported_end", "n_contacts",
                  "min_dist_m", "max_dist_m", "max_gap_s", "unknown_reasons", "port_context",
                  "closest", "separation")
LIMITS = ("Proximity only: reports of two different vessels within 500 m and 60 s, at low or "
          "unknown speed. Port context is unknown, so long slow contacts here may be berthed or "
          "anchored vessels. Judge the observed pattern only, never intent.")
# GS-06 gap units: observations only. Excluded on purpose (blinding, #11): coverage_status, status,
# reasons, and the threshold-derived supported_bins / supported_fraction / observed_to_baseline.
GAP_FIELDS = ("window_start", "window_end", "duration_minutes", "endpoints", "endpoint_separation_km",
              "bin_minutes", "peer_rule", "peer_counts", "observed_mean_peers", "baseline_mean_peers",
              "baseline_windows")
GAP_LIMITS = ("A gap is a period with no received AIS report from this vessel in the published "
              "(one-minute filtered) source; it does not show that the transmitter was off. The route "
              "between the two endpoints is unobserved, and peer counts show reception for those peers "
              "only. Judge the observed pattern only, never intent.")


def _text(x) -> bool:
    return isinstance(x, str) and bool(x.strip())


def _protocol(p: dict) -> dict:
    if not (_text(p.get("id")) and _text(p.get("rubric"))):
        raise ValueError("protocol needs an id and a rubric")
    for field in ("reviewers", "reason_codes"):
        v = p.get(field)
        if not isinstance(v, list) or not v or not all(map(_text, v)) or len(set(v)) != len(v):
            raise ValueError(f"protocol needs distinct {field}")
    if len(p["reviewers"]) != 2:
        raise ValueError("protocol needs exactly two reviewers")
    c = p.get("confidence")
    if type(c) not in (int, float) or not math.isfinite(c) or not 0 < c < 1:
        raise ValueError("protocol confidence must lie strictly between zero and one")
    return {k: p[k] for k in ("id", "rubric", "reason_codes", "reviewers", "confidence")}


def _allocate(pops: dict, total: int) -> dict:
    """Largest-remainder proportional allocation of ``total`` over strata populations."""
    n = sum(pops.values())
    if not n or total <= 0:
        return {s: 0 for s in pops}
    exact = {s: total * p / n for s, p in pops.items()}
    out = {s: int(v) for s, v in exact.items()}
    for s in sorted(pops, key=lambda s: (-(exact[s] - out[s]), s))[:total - sum(out.values())]:
        out[s] += 1
    return out


def _allocate_floor1(pops: dict, total: int) -> dict:
    """Floor-1 largest remainder (#11): one unit per non-empty stratum, the rest proportional to
    each stratum's remaining size, never above its population."""
    nonempty = {s: p for s, p in pops.items() if p > 0}
    if not nonempty:
        return {s: 0 for s in pops}
    if total < len(nonempty):
        raise ValueError(f"floor-1 allocation needs at least {len(nonempty)} units, one per non-empty "
                         f"stratum; {total} requested")
    extra = _allocate({s: p - 1 for s, p in nonempty.items()}, total - len(nonempty))
    return {s: (1 + extra.get(s, 0)) if pops[s] > 0 else 0 for s in pops}


ALLOCATIONS = {"proportional": _allocate, "floor1": _allocate_floor1}


def calibration_draw(frame: dict, protocol: dict, *, flagged: int, unflagged: int, seed: int,
                     config_seed: int, allocation: str = "proportional") -> dict:
    proto = _protocol(protocol)
    if allocation not in ALLOCATIONS:
        raise ValueError(f"unknown allocation {allocation!r}; use one of {sorted(ALLOCATIONS)}")
    if type(seed) is not int or seed == config_seed:
        raise ValueError("calibration needs its own integer seed, a distinct seed from the holdout sampling_seed")
    if any(u["slice"] == "holdout" for u in frame["units"]):
        raise ValueError("calibration draws never take holdout units")
    groups = {}
    for u in frame["units"]:
        groups.setdefault(u["stratum"], []).append(u["id"])
    quotas = {}
    for kind, total in (("flagged", flagged), ("unflagged", unflagged)):
        if type(total) is not int or total < 0:
            raise ValueError("sample sizes must be non-negative integers")
        quotas.update(ALLOCATIONS[allocation]({s: len(v) for s, v in groups.items() if s.startswith(kind + ":")}, total))
    drawn = {s: q for s, q in quotas.items() if q > 0}
    rec = {"schema": CAL_SCHEMA, "mode": "calibration", "protocol": proto,
           "frame_hash": gs10.fingerprint(frame["units"]),
           "frame_source": {k: frame[k] for k in ("receipt_sha256", "source_snapshot", "config_hash", "rules")},
           "seed": seed, "allocation": allocation, "quotas": dict(sorted(quotas.items())),
           "not_drawn": {s: len(groups[s]) for s in sorted(groups) if s not in drawn},
           "draw": draw_sample({s: groups[s] for s in drawn}, drawn, seed=seed)}
    rec["fingerprint"] = gs10.fingerprint(rec)
    return rec


def review_set_from_calibration(rec: dict) -> dict:
    body = {k: v for k, v in rec.items() if k != "fingerprint"}
    if rec.get("schema") != CAL_SCHEMA or rec.get("mode") != "calibration" or gs10.fingerprint(body) != rec.get("fingerprint"):
        raise ValueError("calibration record does not match its fingerprint")
    return {"mode": "calibration", "fingerprint": rec["fingerprint"], "protocol": _protocol(rec["protocol"]),
            "draw": rec["draw"], "frame_hash": rec["frame_hash"]}


def load_review_set(path, *, approved_path=APPROVED) -> dict:
    doc = json.loads(Path(path).read_text())
    if doc.get("schema") == CAL_SCHEMA:
        return review_set_from_calibration(doc)
    if doc.get("schema") != "gs10-review-manifest-v1":
        raise ValueError("not a calibration record or a GS-10 review manifest")
    rec = gs10_manifest.read(path)  # reproduces it from its inputs, or raises
    if rec["status"] != "ready_for_owner_review" or rec["draw"] is None:
        raise ValueError(f"GS-10 manifest is {rec['status']} (blocked manifests have no draw to review)")
    approved = {a.get("fingerprint") for a in json.loads(Path(approved_path).read_text())["approved"]}
    if rec["fingerprint"] not in approved:
        raise ValueError("holdout manifest is not PO-approved in docs/gs10_approved_manifests.json")
    return {"mode": "holdout", "fingerprint": rec["fingerprint"], "protocol": _protocol(rec["request"]["protocol"]),
            "draw": rec["draw"], "frame_hash": rec["frame_hash"]}


def _drawn(rs: dict) -> list:
    return [i for s in sorted(rs["draw"]) for i in rs["draw"][s]["ids"]]


def _gap_view(row: dict) -> dict:
    ev, coords = row["evidence"], (row.get("geometry") or {}).get("coordinates")
    if not (isinstance(coords, list) and len(coords) == 2):
        raise ValueError("a reviewable gap needs its two endpoint positions")
    (lon_a, lat_a), (lon_b, lat_b) = coords
    view = {"window_start": row["window_start"], "window_end": row["window_end"],
            "endpoints": {"before": {"lat": lat_a, "lon": lon_a}, "after": {"lat": lat_b, "lon": lon_b}}}
    view.update({k: ev[k] for k in GAP_FIELDS if k not in view})
    return view


def build_bundle(rs: dict, frame: dict, inventory: dict, display: list | None = None) -> dict:
    kind = frame.get("kind")
    detector = {"gs07_review_frame": "gs07", "gs06_review_frame": "gs06"}.get(kind)
    if detector is None:
        raise ValueError(f"unknown review frame kind {kind!r}")
    if inventory.get("detector") != detector:
        raise ValueError(f"inventory is {inventory.get('detector')!r} but the frame is {detector}")
    if detector == "gs07" and display is None:
        raise ValueError("close-pair bundles need the private display records (gs07_display_extract.py)")
    if gs10.fingerprint(frame["units"]) != rs["frame_hash"]:
        raise ValueError("frame differs from the one the review set was drawn from")
    rows = {u["review_ref"]: u["evidence"] for u in inventory["units"]}
    if detector == "gs06":
        return _bundle(rs, frame, "gs06", GAP_LIMITS, [
            {"unit": uid, "participants": frame_vessels(frame)[uid],
             "gaps": sorted((_gap_view(rows[ref]) for ref in _members(frame, uid, rows)),
                            key=lambda g: (g["window_start"], g["window_end"]))}
            for uid in _drawn(rs)])
    by_key = {d["segment_key"]: d for d in display}
    vessels = frame_vessels(frame)
    units = []
    for uid in _drawn(rs):
        segs = []
        for ref in _members(frame, uid, rows):
            key = hashlib.sha256(json.dumps(rows[ref], sort_keys=True).encode()).hexdigest()[:32]
            if key not in by_key:
                raise ValueError("display record missing for a member segment")
            d = by_key[key]
            segs.append({k: d[k] for k in SEGMENT_FIELDS})
        units.append({"unit": uid, "participants": vessels[uid],
                      "segments": sorted(segs, key=lambda s: (s["window_start"], s["window_end"]))})
    return _bundle(rs, frame, "gs07", LIMITS, units)


def frame_vessels(frame: dict) -> dict:
    return {u["id"]: u["vessels"] for u in frame["units"]}


def _members(frame: dict, uid: str, rows: dict) -> list:
    """A drawn unit's member refs, each bound to the inventory and to the unit's own vessels.

    The review set's ``frame_hash`` covers ``frame["units"]`` only, so a member list moved to
    another unit would otherwise be shown under the wrong vessels.
    """
    if uid not in frame["members"]:
        raise ValueError(f"drawn unit {uid!r} is not in the frame")
    vessels = sorted(frame_vessels(frame)[uid])
    refs = frame["members"][uid]
    for ref in refs:
        if ref not in rows:
            raise ValueError(f"member {ref!r} of drawn unit {uid!r} is not in the inventory")
        if sorted(rows[ref]["participants"]) != vessels:
            raise ValueError(f"member {ref!r} participants differ from drawn unit {uid!r}'s vessels")
    return refs


def _bundle(rs: dict, frame: dict, detector: str, limits: str, units: list) -> dict:
    order = lambda u: hashlib.sha256((rs["fingerprint"] + u["unit"]).encode()).hexdigest()
    p = rs["protocol"]
    return {"schema": BUNDLE_SCHEMA, "mode": rs["mode"], "review_fingerprint": rs["fingerprint"],
            "detector": detector, "limits": limits,
            "protocol": {k: p[k] for k in ("id", "rubric", "reason_codes", "reviewers")},
            "units": sorted(units, key=order)}


def _check_vote(v: dict, ids: set, codes: set, who: str) -> None:
    if set(v) != {"unit", "label", "reason_codes", "note", "voted_at"}:
        raise ValueError(f"{who}: vote fields differ from the format")
    if v["unit"] not in ids:
        raise ValueError(f"{who}: vote for a unit outside the draw")
    if v["label"] not in LABELS:
        raise ValueError(f"{who}: unknown label {v['label']!r}")
    rc = v["reason_codes"]
    if not isinstance(rc, list) or not rc or len(set(rc)) != len(rc) or not set(rc) <= codes:
        raise ValueError(f"{who}: every vote needs at least one protocol reason code")
    if not isinstance(v["note"], str) or not _text(v["voted_at"]):
        raise ValueError(f"{who}: note must be text and voted_at set")


def _reason(v: dict) -> str:
    reason = "; ".join(sorted(v["reason_codes"]))
    return reason + ("; " + v["note"].strip() if v["note"].strip() else "")


def merge(rs: dict, votes: list, adjudication: dict | None = None) -> dict:
    p = rs["protocol"]
    ids, codes = set(_drawn(rs)), set(p["reason_codes"])
    if len(votes) != 2:
        raise ValueError("exactly two reviewers' vote files are required")
    by_reviewer = {}
    for doc in votes:
        if doc.get("schema") != VOTES_SCHEMA or doc.get("manifest_fingerprint") != rs["fingerprint"]:
            raise ValueError("vote file is not for this review set")
        who = doc.get("reviewer")
        if who not in p["reviewers"] or who in by_reviewer:
            raise ValueError("vote files must come from the protocol's two distinct reviewers")
        seen = {}
        for v in doc["votes"]:
            _check_vote(v, ids, codes, who)
            if v["unit"] in seen:
                raise ValueError(f"{who}: duplicate vote")
            seen[v["unit"]] = v
        if set(seen) != ids:
            raise ValueError(f"{who}: votes do not cover the draw exactly")
        by_reviewer[who] = seen
    if len({d.get("evidence_bundle_sha256") for d in votes}) != 1:
        raise ValueError("the two reviewers saw different evidence bundles")
    decisions = {}
    if adjudication is not None:
        if adjudication.get("schema") != ADJ_SCHEMA or adjudication.get("manifest_fingerprint") != rs["fingerprint"]:
            raise ValueError("adjudication is not for this review set")
        if not _text(adjudication.get("adjudicator")) or adjudication["adjudicator"] in p["reviewers"]:
            raise ValueError("the adjudicator must not be one of the two reviewers")
        for d in adjudication["decisions"]:
            _check_vote(dict(d, voted_at="-"), ids, codes, "adjudicator")
            if d["unit"] in decisions:
                raise ValueError("adjudicator: duplicate decision")
            decisions[d["unit"]] = (d["label"], _reason(d))
    stratum_of = {i: s for s, d in rs["draw"].items() for i in d["ids"]}
    records, units = [], []
    for uid in _drawn(rs):
        res = gs10.resolve({w: (by_reviewer[w][uid]["label"], _reason(by_reviewer[w][uid]))
                            for w in sorted(by_reviewer)}, decisions.get(uid))
        records.append(res)
        s = stratum_of[uid]
        units.append({"unit": uid, "stratum": s, "probability": rs["draw"][s]["probability"],
                      "weight": rs["draw"][s]["weight"], **res})
    label = {u["unit"]: u["label"] for u in units}
    unresolved = [u["unit"] for u in units if u["label"] is None]
    strata = {s: {"population": d["population"], "probability": d["probability"], "weight": d["weight"],
                  "labels": [label[i] for i in d["ids"]]} for s, d in sorted(rs["draw"].items())}
    weighted = None if unresolved else gs10.weighted(
        [(d["population"], d["labels"]) for d in strata.values()], confidence=p["confidence"])
    return {"schema": MERGE_SCHEMA, "mode": rs["mode"], "review_fingerprint": rs["fingerprint"],
            "evidence_bundle_sha256": votes[0]["evidence_bundle_sha256"],
            "status": "needs_adjudication" if unresolved else "resolved", "unresolved": unresolved,
            "agreement_rate": gs10.agreement_rate(records), "units": units, "strata": strata,
            "weighted": weighted}
