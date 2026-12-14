"""GS-17 (U2 slice): bounded UI snapshot of one GS-07 close-pair day for the map page.

Inputs:
* the private display file written by ``scripts/gs07_display_extract.py`` (MMSIs; never commit);
* its identifier-free display receipt;
* the reviewed GS-07 receipt for the same day (``docs/gs07_silver_day_parity_yarn_run.json``).

The snapshot loads **every** segment (all four statuses), so nothing is hidden; the page shows
``candidate`` by default and draws at most ``page_size`` markers at a time, with paging. The
day's segment count is bounded by the GS-07 run itself (``encounter_silver_max_rows`` fixes).

It fails closed unless the three inputs agree: the display file's bytes match the display
receipt; the display receipt's events digest, count, snapshot, config hash and region
match the GS-07 receipt (the extract's code may be newer: the events digest binds it to the
reviewed run, and both code versions are recorded); per-status counts and total contacts reconcile with the GS-07 summary
and whole-day parity; and every record is shaped as ``close_pair_display`` writes it.

A second, separate layer can carry GS-06 gap candidates: a U1 pilot snapshot (its own day,
banner, provenance and ``PILOT_ANCHOR`` check, unchanged), per the PO decision on #18. The page
draws one layer at a time and never presents the two days as one.

The real-data label ``PILOT_SAMPLE`` needs more than internal consistency: both receipts must be
the committed files with exactly the reviewed digests pinned in ``ANCHOR`` (a reviewed code
change). Otherwise the snapshot is built but labelled ``UNVERIFIED_RUN``. This guards against
changed data files, not changed code. The output holds MMSIs: write it to a git-ignored path.
"""
from __future__ import annotations

from collections import Counter
import hashlib
import json
import math
import os
from pathlib import Path
import re
import tempfile

from ghost_ships.detectors import close_pairs_day as cpd
from ghost_ships.detectors import coverage_gaps as cg

VERIFIED, UNVERIFIED = "PILOT_SAMPLE", "UNVERIFIED_RUN"
DOCS = Path(__file__).resolve().parents[3] / "docs"
# Reviewed digests of the committed receipts. The display receipt digest is set by the PR that
# commits the reviewed YARN display run; until then every snapshot is UNVERIFIED_RUN.
ANCHOR = {
    "gs07_receipt": DOCS / "gs07_silver_day_parity_yarn_run.json",
    "gs07_receipt_sha256": "fb737b7e863a8ab252d9009d3eb86ef63868be67f510a7d6540c454943e28bda",
    "display_receipt": DOCS / "gs07_display_extract_yarn_run.json",
    "display_receipt_sha256": "9fe9e4545635214baa485547cc1e4b7f0e21c26c1b0b8267d5327df9e58add9b",
}
OK_STATUS = "gs07_silver_day_ok_pair_with_yarn_status"
DEFAULT_STATUS = "candidate"
GAP_NOTE = ("Not loaded. PO decision on #18: the gap layer is the reviewed GS-06 pilot day "
            "(2024-02-05, U1's run), not 2024-01-02, whose four-week baseline is outside the data. "
            "Build with --gap-run pointing at that pilot run to load it.")
RECORD_KEYS = {"segment_key", "detector", "participants", "status", "evidence", "unknown_reasons",
               "window_start", "window_end", "supported_start", "supported_end", "supported_hours",
               "n_contacts", "min_dist_m", "max_dist_m", "max_gap_s", "port_context", "closest",
               "separation"}
_TS = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z")
_MMSI = re.compile(r"\d{9}")
_KEY = re.compile(r"[0-9a-f]{32}")


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def _num(v, lo=-math.inf, hi=math.inf) -> bool:
    return type(v) in (int, float) and lo <= v <= hi  # the range test also rejects NaN


def _check_record(r: dict) -> None:
    ref = r.get("segment_key")
    if set(r) != RECORD_KEYS:
        raise ValueError(f"display record keys differ from the extract format (segment {ref})")
    if not (isinstance(ref, str) and _KEY.fullmatch(ref)):
        raise ValueError("segment_key must be 32 lowercase hex digits")
    if r["detector"] != "close_pair":
        raise ValueError(f"unexpected detector {r['detector']!r} (segment {ref})")
    parts = r["participants"]
    if not (isinstance(parts, list) and len(parts) == 2 and parts[0] != parts[1]
            and all(isinstance(m, str) and _MMSI.fullmatch(m) for m in parts)):
        raise ValueError(f"participants must be two distinct nine-digit MMSIs (segment {ref})")
    if r["status"] not in cpd.STATUSES:
        raise ValueError(f"unexpected status {r['status']!r} (segment {ref})")
    if r["port_context"] != "unknown":
        raise ValueError(f"port context must be unknown (segment {ref})")
    for k in ("window_start", "window_end", "supported_start", "supported_end"):
        if not (isinstance(r[k], str) and _TS.fullmatch(r[k])):
            raise ValueError(f"{k} is not a UTC timestamp (segment {ref})")
    sep = r["separation"]
    if not (isinstance(sep, list) and len(sep) == r["n_contacts"] and sep):
        raise ValueError(f"separation must hold one point per contact (segment {ref})")
    if not all(isinstance(p, list) and len(p) == 2 and type(p[0]) is int and p[0] >= 0
               and _num(p[1], 0) for p in sep):
        raise ValueError(f"separation points must be [seconds >= 0, metres] (segment {ref})")
    if [p[0] for p in sep] != sorted(p[0] for p in sep):
        raise ValueError(f"separation points are not in time order (segment {ref})")
    if min(p[1] for p in sep) != r["min_dist_m"]:
        raise ValueError(f"separation minimum differs from min_dist_m (segment {ref})")
    c = r["closest"]
    ok = (isinstance(c, dict) and set(c) == {"t", "dist_m", "a", "b"} and c["dist_m"] == r["min_dist_m"]
          and isinstance(c["t"], str) and _TS.fullmatch(c["t"])
          and [c["a"].get("mmsi"), c["b"].get("mmsi")] == parts
          and all(set(c[s]) == {"mmsi", "t", "lat", "lon"} and _num(c[s]["lat"], -90, 90)
                  and _num(c[s]["lon"], -180, 180) and isinstance(c[s]["t"], str)
                  and _TS.fullmatch(c[s]["t"]) for s in ("a", "b")))
    if not ok:
        raise ValueError(f"closest approach must be two observed fixes, one per participant (segment {ref})")


def _provenance(gs07_receipt: Path, display_receipt: Path, anchor: dict) -> dict:
    checks = {}
    for name in ("gs07_receipt", "display_receipt"):
        path, want = (gs07_receipt, display_receipt)[name == "display_receipt"], anchor[f"{name}_sha256"]
        if want is None:
            checks[name] = "fail: no reviewed digest pinned yet"
        elif Path(path).resolve() != Path(anchor[name]).resolve():
            checks[name] = f"fail: not the committed {Path(anchor[name]).name}"
        elif _sha256(Path(path)) != want:
            checks[name] = "fail: content differs from the reviewed digest"
        else:
            checks[name] = "pass"
    return {"verified": all(v == "pass" for v in checks.values()), "checks": checks}


def _gap_layer(gap: dict, cp_day: str) -> dict:
    """The U1 pilot snapshot as a separate layer: its own day, banner and provenance, unchanged.

    ``gap`` must be a document from ``ghost_ships.ui.snapshot.build_snapshot`` (the U1 evidence
    contract and ``PILOT_ANCHOR`` check apply there); this only checks it is that shape.
    """
    from ghost_ships.ui import snapshot as u1
    if gap.get("data_provenance") not in (u1.VERIFIED, u1.UNVERIFIED):
        raise ValueError("gap layer must be a U1 snapshot (PILOT_SAMPLE or UNVERIFIED_RUN)")
    events, manifest = gap["events"], gap["manifest"]
    if manifest.get("events_in_snapshot") != len(events):
        raise ValueError("gap layer event count differs from its manifest")
    for e in events:
        if e.get("detector") != cg.DETECTOR:
            raise ValueError(f"gap layer holds a non-gap event ({e.get('detector')!r})")
        if e.get("disposition") not in u1.LOADED:
            raise ValueError(f"gap layer holds an event with disposition {e.get('disposition')!r}")
    day = gap["scope"]["eval_date"]
    return {"status": "loaded", "date": day, "data_provenance": gap["data_provenance"],
            "verified": gap["data_provenance"] == u1.VERIFIED and manifest["provenance"]["verified"] is True,
            "banner": f"Q1 gaps: {day} (pilot day; close pairs: {cp_day}) — {gap['banner']}",
            "scope": gap["scope"], "manifest": manifest, "events": events}


def build_snapshot(display_path, *, gs07_receipt=None, display_receipt=None, anchor=None,
                   page_size: int, coastline=None, gap=None) -> dict:
    if type(page_size) is not int or page_size < 1:
        raise ValueError("page_size must be a positive integer")
    anchor = ANCHOR if anchor is None else anchor
    gs07_receipt = Path(gs07_receipt or anchor["gs07_receipt"])
    display_receipt = Path(display_receipt or anchor["display_receipt"])
    display_path = Path(display_path)
    r = json.loads(gs07_receipt.read_text())
    d = json.loads(display_receipt.read_text())

    if r.get("status") != OK_STATUS or (r.get("day_parity") or {}).get("equal") is not True:
        raise ValueError("GS-07 receipt is not a passing whole-day parity run")
    if _sha256(display_path) != d["display"]["sha256"]:
        raise ValueError("display file differs from its receipt's sha256")
    if (d["events"]["sha256"], d["events"]["count"]) != (r["events"]["sha256"], r["events"]["count"]):
        raise ValueError("display receipt's events digest/count differ from the GS-07 receipt")
    snapshot_id = r["selection"]["source_snapshot"]
    for k, want in (("source_date", r["source_date"]), ("source_snapshot", snapshot_id),
                    ("config_hash", r["config_hash"]), ("region", r["region"])):
        if d.get(k) != want:
            raise ValueError(f"display receipt {k} differs from the GS-07 receipt")

    records = [json.loads(line) for line in display_path.read_text().splitlines() if line.strip()]
    if not (len(records) == d["display"]["count"] == r["events"]["count"]):
        raise ValueError("display record count differs from the receipts")
    for rec in records:
        _check_record(rec)
    if len({rec["segment_key"] for rec in records}) != len(records):
        raise ValueError("segment keys are not unique")
    status = Counter(rec["status"] for rec in records)
    by_status = {k: status.get(k, 0) for k in cpd.STATUSES}
    if not (by_status == r["summary"]["segments_by_status"] == d["segments_by_status"]):
        raise ValueError(f"segments_by_status {by_status} do not reconcile with the receipts")
    contacts = sum(rec["n_contacts"] for rec in records)
    if not (contacts == r["day_parity"]["segment_contacts"] == d["display"]["separation_points"]):
        raise ValueError("contact totals do not reconcile with whole-day parity")

    prov = _provenance(gs07_receipt, display_receipt, anchor)
    day, region = r["source_date"], r["region"]["name"]
    if prov["verified"]:
        banner = (f"PILOT SAMPLE (1 day {day}, region {region}) — real NOAA AIS via GS-05 silver "
                  f"snapshot {snapshot_id[:12]}…; GS-07 close-pair search {r['code_sha']}. "
                  "Proximity only: candidates for review, not findings or confirmed encounters. "
                  "Port context unknown.")
    else:
        failed = sorted(k for k, v in prov["checks"].items() if v != "pass")
        banner = (f"UNVERIFIED RUN ({day}, region {region}) — receipts not the reviewed ones "
                  f"({', '.join(failed)}). Do not treat as real-data evidence. "
                  "Proximity only: candidates for review, not findings or confirmed encounters. "
                  "Port context unknown.")
    t = r["thresholds"]
    limits = (f"Proximity only: reports of two different vessels within {t['encounter_max_meters']} m "
              f"and {t['encounter_time_tolerance_seconds']} s, both at or below "
              f"{t['encounter_max_knots']} kn or with unknown speed; a candidate has a supported span "
              f"of at least {t['encounter_min_hours']} h. Port context is unknown (the ports layer "
              "is not wired in), so long slow contacts here are likely berthed or anchored vessels. "
              "Not a finding about any vessel.")

    gap_layer = _gap_layer(gap, day) if gap is not None else {
        "status": "not_loaded", "date": None, "data_provenance": None, "verified": False,
        "banner": None, "note": GAP_NOTE, "scope": None, "manifest": None, "events": []}
    cp_banner = (f"Close pairs: {day}" + (f" (gaps: {gap_layer['date']} pilot day)" if gap is not None else "")
                 + f" — {banner}")
    view = dict(r["region"]["selection_box"])
    if gap is not None:
        gv = gap["view"]
        view = {"south": min(view["south"], gv["south"]), "west": min(view["west"], gv["west"]),
                "north": max(view["north"], gv["north"]), "east": max(view["east"], gv["east"])}
    if coastline is not None:
        from ghost_ships.ui import snapshot as u1
        basemap = {"source": "Natural Earth 1:10m coastline", "attribution": u1.NATURAL_EARTH,
                   "file_sha256": _sha256(Path(coastline)), "lines": u1.coastline_lines(coastline, view),
                   "note": "Display context only; not used by any detector."}
    else:
        basemap = {"source": None, "attribution": None, "file_sha256": None, "lines": [],
                   "note": "Coastline not loaded (fetch it with scripts/fetch_reference.py)."}

    segments = sorted(records, key=lambda x: (x["window_start"], x["segment_key"]))
    return {
        "data_provenance": VERIFIED if prov["verified"] else UNVERIFIED,
        "banner": banner,
        "limits": limits,
        "scope": {"date": day, "region": r["region"]},
        "view": view,
        "layers": {
            "close_pair": {"status": "loaded", "date": day, "detector": "GS-07 close-pair search",
                           "code_sha": r["code_sha"], "segments": len(records),
                           "data_provenance": VERIFIED if prov["verified"] else UNVERIFIED,
                           "verified": prov["verified"], "banner": cp_banner},
            "gap": gap_layer,
        },
        "manifest": {
            "events_sha256": r["events"]["sha256"],
            "display_sha256": d["display"]["sha256"],
            "source_snapshot": snapshot_id,
            "config_hash": r["config_hash"],
            "code_sha": r["code_sha"],
            "display_code_sha": d.get("code_sha"),
            "segments_in_snapshot": len(records),
            "segments_by_status": by_status,
            "contacts": contacts,
            "markers": len(records),
            "default_status": DEFAULT_STATUS,
            "page_size": page_size,
            "provenance": prov,
        },
        "basemap": basemap,
        "segments": segments,
    }


def write_snapshot(doc: dict, out, *, overwrite: bool = False) -> Path:
    out = Path(out)
    if out.exists() and not overwrite:
        raise FileExistsError(f"{out} exists; pass overwrite to replace it")
    out.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=out.parent, prefix=".u2-", suffix=".json")
    with os.fdopen(fd, "w") as fh:
        json.dump(doc, fh, sort_keys=True, separators=(",", ":"), allow_nan=False)
    os.replace(tmp, out)
    return out
