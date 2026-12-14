"""GS-08 identity/position evidence checks: pure-Python reference implementation (T3).

Output is *candidate* position/identity inconsistency for human review. An identity
conflict is a conflict: nothing here shows spoofing, a second physical transmitter, a
cloned hull or any intent (PLAN.md section 5, T3; AGENT_RULES.md rule 2).

Input is GS-05 ``silver/positions`` rows (docs/silver_positions_contract.md), validated
strictly; a row outside the contract fails closed. Validation covers shape and internal
consistency only: a real calendar ``source_date`` matching ``source_file``, 64-hex keys,
one ``source_snapshot`` per call and one ``source_sha256`` per source day. It cannot show
that a digest, snapshot or row key belongs to a real archive or row; that needs GS-05 to
bind rows to a verified lake. Rows from different snapshots are rejected, never merged. Three paths never share a code path:

1. **Duplicates** -- same MMSI, same second, same point. Physical rows and the GS-05
   exact raw multiplicity are kept; no speed is computed.
2. **Same-time conflicts** -- same MMSI, same second, different points. Reported with
   their separation, never as infinite-speed travel and never with a chosen winner.
   The GS-05 ``same_time_conflict`` flag must agree with what is recomputed here.
3. **Positive elapsed time** -- consecutive distinct report times of one MMSI. Every
   point pair gets a nominal implied speed and a clock-bounded lower bound that allows
   each timestamp to be off by ``clock_tolerance_s``. Only a lower bound above the review
   threshold is ``exceeds_review_threshold``; a nominal-only excess is ``clock_sensitive``.

Persistence is evaluated per **episode**: a run of report seconds of one MMSI with no gap
longer than ``episode_max_gap_s``. Tracks, isolated jumps and multi-track records reset at
each such gap, so a return hours later cannot add switches to an earlier episode.

Within an episode, every distinct point is assigned, in time order, to the existing track whose
last point it can reach without the clock-bounded speed exceeding the threshold (closest
first), otherwise to a new track. A single point that jumps away and back while its track
stays below ``clone_min_track_fixes`` is an ``isolated_jump`` (consistent with a bad fix).
A ``persistent_multi_track_candidate`` needs at least two tracks with enough fixes,
persistence counted per second (``clone_min_alternations`` switches between seconds where
exactly one track reports, or co-presence of several tracks in ``clone_min_alternations + 1``
distinct seconds), and at least one pair of fixes on different tracks within
``clone_window_s`` and at least ``clone_min_sep_m`` apart. Anything less with two or
more tracks is ``transient_multi_track`` with the failing reasons listed.

Static identity fields (vessel name, IMO, call sign, type) come from bronze, not silver,
and are reported by ``static_identity_report`` with the provider-correction limitation:
NOAA/BOEM correct some identity attributes using AVID, so raw broadcast churn is not
recoverable from this source.

This module is the single-machine reference and the decision code. A local-mode Spark
path (``identity_evidence_spark``) partitions by MMSI and calls this module's
``check_identity_evidence`` on executors; it is tested for exact parity on fixtures, a
bounded local probe, and a persisted GS-05 silver day read by ``identity_evidence_silver``
(``scripts/gs08_silver_day.py``), and has now been run on YARN against GS-05's real
published 2024-01-02 day (``docs/gs08_silver_day_yarn_run.json``, 7,292,731 rows,
paired with ``docs/gs08_silver_day_yarn_status.txt`` showing FINISHED/SUCCEEDED).

Every record carries a stable ``event_id`` (detector, version, config hash, source
snapshot, kind, MMSI, times and sorted row keys); with an optional ``window`` the output
flags records near the window's edges as censored and counts edge episodes.

Not yet done: carrying track state across windows (GS-09 replay state), the versioned
GS-05 event schema (these IDs follow its recipe but are GS-08-local), class-sensitive
thresholds, and any calibrated threshold.
"""
from __future__ import annotations

import bisect
import datetime
import hashlib
import json
import math
import re
from collections import Counter, defaultdict
from dataclasses import dataclass
from typing import NamedTuple

from ghost_ships.common.geo import NM_PER_M, haversine_m, implied_knots
from ghost_ships.detectors.spoofing import is_clone
from ghost_ships.ingest.validation import classify

DETECTOR = "gs08_identity_evidence"
DETECTOR_VERSION = "gs08-reference-0.1"  # bump when any output-affecting rule changes

CHECK_LIMITATIONS = (
    "Candidates are position/identity inconsistencies for human review, not proof of "
    "spoofing, of a second transmitter, of a cloned hull or of any intent.",
    "A single implied-speed outlier is consistent with a bad fix; only persistence across "
    "several fixes is reported as a multi-track candidate.",
    "Same-time separated reports are conflict evidence and never receive a travel speed; "
    "which report is true is unknown.",
    "The review speed threshold is not a physical impossibility; fast craft, aircraft and "
    "shared or misconfigured MMSIs are plausible explanations.",
    "The clock tolerance covers timestamp error only up to the configured bound; larger "
    "receiver clock offsets can still produce apparent speed outliers.",
    "Static identity fields are provider-modified (NOAA/BOEM corrections using AVID) and "
    "are not used by these checks; see static_identity_report.",
    "Track assignment is a deterministic greedy heuristic; persistence resets at gaps longer "
    "than the episode gap and at window boundaries (no cross-window state). A multi-track "
    "pattern whose whole-run tracks genuinely need fixes from more than one episode to "
    "reach clone_min_track_fixes is reported as a split_patterns record "
    "(censored_by_episode_gap, bound to the run's source_snapshot), never as a candidate; "
    "load-bearing is judged per pair of tracks, so a pattern already fully observable "
    "inside a single episode gets no split record and does not suppress a split of other "
    "tracks, and its tracks are not re-paired across gaps. Separately, a "
    "cross-gap pair may be reported on the positive-dt speed path as exceeds_review_threshold "
    "(its clock-bounded lower bound exceeds the review threshold) or as clock_sensitive (only "
    "its nominal speed does, which a gap just past the clock-tolerance margin can still "
    "produce); a slow cross-gap pair leaves no reported edge either, so a split can be "
    "entirely silent (no multi-track record, no split_patterns record, no speed edge). "
    "Across a window boundary no cross-window edge exists at all, since no state crosses a "
    "window. When the caller declares the window, records whose episodes lie within the "
    "episode gap of an edge are flagged left_censored/right_censored and edge episodes are "
    "counted; without a declared window, censoring is not evaluated (flags are null).",
    "Input checks cover shape and consistency only (real source day, one snapshot, one "
    "digest per day); they do not authenticate archives or rows until GS-05 binds rows "
    "to a verified lake.",
)

STATIC_FIELDS = ("vessel_name", "imo", "call_sign", "vessel_type")
STATIC_LIMITATIONS = (
    "MarineCadastre static fields (vessel_name, imo, call_sign, vessel_type) may have been "
    "corrected by the provider using AVID, and the source does not mark which values changed.",
    "Raw broadcast identity churn is therefore not recoverable from these fields: distinct "
    "values are post-correction values, not counts of transmitted identities.",
    "A missing value is never a new identity; renames, ownership changes, MMSI reassignment "
    "and data-entry variants are plausible explanations for distinct values.",
    "Counts cover only the supplied rows, not a full year unless the input covers one.",
)

_REQUIRED = ("date", "source_date", "source_file", "source_sha256", "source_row_key",
             "source_snapshot", "schema_version", "mmsi", "event_time_utc", "longitude",
             "latitude", "sog_knots", "qc_flags", "same_time_conflict",
             "duplicate_multiplicity")
_MMSI = re.compile(r"[0-9]{9}\Z")
_HEX64 = re.compile(r"[0-9a-f]{64}\Z")
_DAY = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}\Z")
_UTC_ISO = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z\Z")


@dataclass(frozen=True)
class IdentityParams:
    review_max_knots: float  # teleport_max_knots: review threshold, not physics
    clock_tolerance_s: float  # identity_clock_tolerance_seconds, per timestamp
    clone_window_s: float  # clone_window_minutes * 60
    clone_min_sep_m: float  # clone_min_separation_meters
    clone_min_track_fixes: int
    clone_min_alternations: int  # switches between single-track seconds (co-presence: +1 seconds)
    episode_max_gap_s: float  # identity_episode_max_gap_minutes * 60: persistence resets here

    def __post_init__(self):
        for name in ("review_max_knots", "clone_min_sep_m", "episode_max_gap_s"):
            if not _finite(getattr(self, name)) or getattr(self, name) <= 0:
                raise ValueError(f"{name} must be a positive finite number")
        for name in ("clock_tolerance_s", "clone_window_s"):
            if not _finite(getattr(self, name)) or getattr(self, name) < 0:
                raise ValueError(f"{name} must be a non-negative finite number")
        for name in ("clone_min_track_fixes", "clone_min_alternations"):
            if type(getattr(self, name)) is not int or getattr(self, name) < 1:
                raise ValueError(f"{name} must be a positive integer")


def params_from_config(cfg: dict) -> IdentityParams:
    """Map configs/config.yaml keys; a missing key fails instead of using a default."""
    keys = ("teleport_max_knots", "identity_clock_tolerance_seconds", "clone_window_minutes",
            "clone_min_separation_meters", "clone_min_track_fixes", "clone_min_alternations",
            "identity_episode_max_gap_minutes")
    missing = [k for k in keys if k not in cfg]
    if missing:
        raise ValueError(f"config missing {missing}")
    return IdentityParams(
        review_max_knots=float(cfg["teleport_max_knots"]),
        clock_tolerance_s=float(cfg["identity_clock_tolerance_seconds"]),
        clone_window_s=float(cfg["clone_window_minutes"]) * 60.0,
        clone_min_sep_m=float(cfg["clone_min_separation_meters"]),
        clone_min_track_fixes=cfg["clone_min_track_fixes"],
        clone_min_alternations=cfg["clone_min_alternations"],
        episode_max_gap_s=float(cfg["identity_episode_max_gap_minutes"]) * 60.0)


class Obs(NamedTuple):
    mmsi: str
    t: float
    time: str  # canonical UTC ISO from the row
    lat: float
    lon: float
    row_key: str
    conflict_flag: bool
    multiplicity: int
    snapshot: str
    source_date: str
    source_sha256: str


class _Point(NamedTuple):
    t: float
    time: str
    lat: float
    lon: float
    row_keys: tuple


def _finite(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)


def obs_from_position(rec: dict) -> Obs:
    """Validate one silver/positions row; fail closed instead of repairing it."""
    if not isinstance(rec, dict):
        raise ValueError("silver position row must be a mapping")
    missing = [k for k in _REQUIRED if k not in rec]
    if missing:
        raise ValueError(f"silver position row missing {missing}")
    if not isinstance(rec["mmsi"], str) or not _MMSI.fullmatch(rec["mmsi"]):
        raise ValueError(f"mmsi must be a nine-digit string, never numeric, got {rec['mmsi']!r}")
    for key in ("source_row_key", "source_snapshot", "source_sha256"):
        if not isinstance(rec[key], str) or not _HEX64.fullmatch(rec[key]):
            raise ValueError(f"{key} must be 64 lowercase hex characters")
    if not isinstance(rec["schema_version"], str) or not rec["schema_version"]:
        raise ValueError("schema_version must be a non-empty string")
    day = rec["source_date"]
    try:
        real_day = (isinstance(day, str) and bool(_DAY.fullmatch(day)) and
                    datetime.datetime.strptime(day, "%Y-%m-%d").strftime("%Y-%m-%d") == day)
    except ValueError:
        real_day = False
    if not real_day:
        raise ValueError(f"source_date must be a real calendar day YYYY-MM-DD, got {day!r}")
    if rec["source_file"] != f"ais-{day}.csv.zst":
        raise ValueError("source_file must match source_date")
    if not isinstance(rec["qc_flags"], list) or not all(isinstance(f, str) for f in rec["qc_flags"]):
        raise ValueError("qc_flags must be a list of strings")
    mult = rec["duplicate_multiplicity"]
    if type(mult) is not int or mult < 1:
        raise ValueError("duplicate_multiplicity must be a positive integer")
    if type(rec["same_time_conflict"]) is not bool:
        raise ValueError("same_time_conflict must be an explicit boolean")
    ts = rec["event_time_utc"]
    if not isinstance(ts, str) or not _UTC_ISO.fullmatch(ts) or rec["date"] != ts[:10]:
        raise ValueError(f"event_time_utc must be canonical UTC ...Z matching date, got {ts!r}")
    t = datetime.datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ").replace(
        tzinfo=datetime.timezone.utc).timestamp()
    lat, lon = rec["latitude"], rec["longitude"]
    if not (_finite(lat) and _finite(lon)) or abs(lat) > 90 or abs(lon) > 180:
        raise ValueError("silver positions must carry valid latitude/longitude")
    sog = rec["sog_knots"]
    if sog is not None and not _finite(sog):
        raise ValueError("sog_knots must be a finite number or null")
    return Obs(rec["mmsi"], t, ts, float(lat), float(lon), rec["source_row_key"],
               rec["same_time_conflict"], mult, rec["source_snapshot"], day,
               rec["source_sha256"])


def _lower_knots(dist_m: float, dt_s: float, tol_s: float) -> float:
    """Smallest speed consistent with both timestamps being off by up to tol_s."""
    denom = dt_s + 2.0 * tol_s
    if denom <= 0:
        return 0.0 if dist_m == 0 else math.inf
    return dist_m * NM_PER_M / (denom / 3600.0)


def _dist(a, b) -> float:
    return haversine_m(a.lat, a.lon, b.lat, b.lon)


def config_hash(params: "IdentityParams") -> str:
    """16-hex digest of every setting; part of each event ID."""
    settings = {k: getattr(params, k) for k in params.__dataclass_fields__}
    return hashlib.sha256(json.dumps(settings, sort_keys=True).encode()).hexdigest()[:16]


def _utc_seconds(ts: str) -> float:
    return datetime.datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ").replace(
        tzinfo=datetime.timezone.utc).timestamp()


def _parse_window(window):
    """None, or (start, end) canonical UTC ``...Z`` strings with start < end (end exclusive)."""
    if window is None:
        return None
    if (not isinstance(window, (tuple, list)) or len(window) != 2 or
            not all(isinstance(w, str) and _UTC_ISO.fullmatch(w) for w in window)):
        raise ValueError("window must be (start, end) canonical UTC ...Z strings")
    start, end = (_utc_seconds(w) for w in window)
    if not start < end:
        raise ValueError("window start must be before window end")
    return tuple(window), start, end


def _event_id(chash: str, snapshot, kind: str, mmsi: str, anchor, row_keys) -> str:
    key = json.dumps([DETECTOR, DETECTOR_VERSION, chash, snapshot, kind, mmsi, anchor,
                      sorted(row_keys)])
    return hashlib.sha256(key.encode()).hexdigest()[:32]


def check_identity_evidence(rows, params: IdentityParams, *, max_records: int,
                            window=None) -> dict:
    """Run the three separate paths and the persistence check over a bounded window.

    ``window`` is optional ``(start, end)`` (UTC ``...Z``, end exclusive) naming the span the
    input covers. With it, every input row must fall inside, and multi-track and split
    records whose episodes lie within ``episode_max_gap_s`` of an edge are flagged
    ``left_censored``/``right_censored`` (the pattern may continue outside the window); edge
    episodes of any kind are counted. Without it, censoring is not evaluated (flags None).
    Window flags never change statuses or event IDs.
    """
    if not isinstance(params, IdentityParams):
        raise ValueError("params must be IdentityParams")
    if type(max_records) is not int or max_records < 1:
        raise ValueError("max_records must be a positive integer")
    parsed = _parse_window(window)
    staged = []
    for rec in rows:
        if len(staged) >= max_records:
            raise ValueError("input exceeds max_records; no partial result")
        staged.append(obs_from_position(rec))
    if len({o.row_key for o in staged}) != len(staged):
        raise ValueError("duplicate source_row_key in input")
    if len({o.snapshot for o in staged}) > 1:
        raise ValueError("rows come from more than one source_snapshot; cross-snapshot lineage "
                         "is not defined, so they are never merged into one evidence window")
    digests = defaultdict(set)
    for o in staged:
        digests[o.source_date].add(o.source_sha256)
    if any(len(v) > 1 for v in digests.values()):
        raise ValueError("one source_date carries more than one source_sha256")
    if parsed is not None:
        _, w_start, w_end = parsed
        outside = [o for o in staged if not w_start <= o.t < w_end]
        if outside:
            raise ValueError(f"{len(outside)} row(s) fall outside the declared window, e.g. "
                             f"{outside[0].time}; refusing to flag censoring against it")

    def edges_of(t_first: float, t_last: float):
        if parsed is None:
            return None, None
        return (t_first - w_start <= params.episode_max_gap_s,
                w_end - t_last <= params.episode_max_gap_s)

    by_mmsi = defaultdict(lambda: defaultdict(list))
    for o in staged:
        by_mmsi[o.mmsi][o.t].append(o)

    thr, tol = params.review_max_knots, params.clock_tolerance_s
    duplicates, conflicts, edges, jumps, multi, splits = [], [], [], [], [], []
    evaluated = 0
    n_episodes = 0
    left_edge = right_edge = 0
    row_provenance = {o.row_key: (o.source_date, o.source_sha256) for o in staged}
    for mmsi in sorted(by_mmsi):
        steps = []  # (t, time, [points]) in time order
        for t in sorted(by_mmsi[mmsi]):
            group = sorted(by_mmsi[mmsi][t], key=lambda o: o.row_key)
            pts = defaultdict(list)
            for o in group:
                pts[(o.lat, o.lon)].append(o)
            points = [_Point(t, group[0].time, lat, lon, tuple(o.row_key for o in pts[(lat, lon)]))
                      for lat, lon in sorted(pts)]
            is_conflict = len(points) > 1
            if any(o.conflict_flag != is_conflict for o in group):
                raise ValueError(f"GS-05 same_time_conflict flag disagrees with recomputed "
                                 f"evidence for {mmsi} at {group[0].time}; refusing to guess")
            # path 1: every repeated point at this second, also inside a conflict
            for lat, lon in sorted(pts):
                rows_here = pts[(lat, lon)]
                if len(rows_here) > 1:
                    duplicates.append({
                        "mmsi": mmsi, "time": group[0].time, "n_rows": len(rows_here),
                        "position": [lon, lat], "in_conflict_group": is_conflict,
                        "exact_raw_multiplicities": [o.multiplicity for o in rows_here],
                        "source_row_keys": [o.row_key for o in rows_here]})
            if is_conflict:  # path 2: conflict evidence, never a speed
                conflicts.append({
                    "mmsi": mmsi, "time": group[0].time, "n_rows": len(group),
                    "n_distinct_positions": len(points),
                    "max_separation_m": max(_dist(a, b) for i, a in enumerate(points)
                                            for b in points[i + 1:]),
                    "positions": [{"position": [lon, lat], "n_rows": len(pts[(lat, lon)]),
                                   "exact_raw_multiplicities":
                                       [o.multiplicity for o in pts[(lat, lon)]],
                                   "source_row_keys": [o.row_key for o in pts[(lat, lon)]]}
                                  for lat, lon in sorted(pts)],
                    "source_row_keys": [o.row_key for o in group]})
            steps.append((t, group[0].time, points))

        # path 3: positive elapsed time only
        for (t0, _, pa), (t1, _, pb) in zip(steps, steps[1:]):
            dt = t1 - t0
            for a in pa:
                for b in pb:
                    evaluated += 1
                    d = _dist(a, b)
                    nominal = implied_knots(a.lat, a.lon, a.t, b.lat, b.lon, b.t)
                    lower = _lower_knots(d, dt, tol)
                    if lower > thr:
                        status = "exceeds_review_threshold"
                    elif nominal > thr:
                        status = "clock_sensitive"
                    else:
                        continue
                    edges.append({
                        "mmsi": mmsi, "time_from": a.time, "time_to": b.time, "dt_s": dt,
                        "distance_m": d, "implied_knots_nominal": nominal,
                        "implied_knots_lower_bound": lower, "status": status,
                        "endpoint_conflict": len(pa) > 1 or len(pb) > 1,
                        "source_row_keys_from": list(a.row_keys),
                        "source_row_keys_to": list(b.row_keys)})

        # Persistence never spans an unsupported gap: tracks, isolated jumps and
        # multi-track records are built per episode, which ends when the MMSI is not
        # heard (with a valid position) for more than episode_max_gap_s.
        episodes = [[steps[0]]] if steps else []
        for prev_step, step in zip(steps, steps[1:]):
            if step[0] - prev_step[0] > params.episode_max_gap_s:
                episodes.append([])
            episodes[-1].append(step)
        n_episodes += len(episodes)
        for ep in episodes:
            left, right = edges_of(ep[0][0], ep[-1][0])
            left_edge += bool(left)
            right_edge += bool(right)
            tracks, label = _assign_tracks(ep, thr, tol)
            sizes = Counter(label.values())
            for i in range(1, len(ep) - 1):
                (_, _, prev), (_, time, cur), (_, _, nxt) = ep[i - 1], ep[i], ep[i + 1]
                if len(prev) == len(cur) == len(nxt) == 1:
                    p, c, n = prev[0], cur[0], nxt[0]
                    if (_lower_knots(_dist(p, c), c.t - p.t, tol) > thr and
                            _lower_knots(_dist(c, n), n.t - c.t, tol) > thr and
                            _lower_knots(_dist(p, n), n.t - p.t, tol) <= thr and
                            sizes[label[c]] < params.clone_min_track_fixes):
                        jumps.append({"mmsi": mmsi, "time": time, "status": "isolated_jump",
                                      "position": [c.lon, c.lat],
                                      "neighbour_times": [p.time, n.time],
                                      "source_row_keys": list(c.row_keys)})
            if len(tracks) > 1:
                record = _multi_track_record(mmsi, ep, tracks, label, params)
                record.update(episode_start=ep[0][1], episode_end=ep[-1][1],
                              episode_seconds=len(ep), left_censored=left,
                              right_censored=right)
                multi.append(record)
        if len(episodes) > 1:
            found = _split_record(mmsi, episodes, params, row_provenance,
                                   staged[0].snapshot)
            if found is not None:
                record, (t_first, t_last) = found
                record["left_censored"], record["right_censored"] = edges_of(t_first, t_last)
                splits.append(record)

    chash = config_hash(params)
    snapshot = staged[0].snapshot if staged else None
    for d in duplicates:
        d["event_id"] = _event_id(chash, snapshot, "duplicate", d["mmsi"],
                                  [d["time"], d["position"]], d["source_row_keys"])
    for c in conflicts:
        c["event_id"] = _event_id(chash, snapshot, "conflict", c["mmsi"], [c["time"]],
                                  c["source_row_keys"])
    for e in edges:
        e["event_id"] = _event_id(chash, snapshot, "speed_edge", e["mmsi"],
                                  [e["time_from"], e["time_to"]],
                                  e["source_row_keys_from"] + e["source_row_keys_to"])
    for j in jumps:
        j["event_id"] = _event_id(chash, snapshot, "isolated_jump", j["mmsi"], [j["time"]],
                                  j["source_row_keys"])
    for m in multi:
        m["event_id"] = _event_id(chash, snapshot, "multi_track", m["mmsi"],
                                  [m["episode_start"], m["episode_end"]],
                                  [k for tr in m["tracks"] for k in tr["source_row_keys"]])
    for sp in splits:
        sp["event_id"] = _event_id(chash, snapshot, "split_pattern", sp["mmsi"],
                                   [tr["start"] for tr in sp["tracks"]],
                                   [k for tr in sp["tracks"] for k in tr["source_row_keys"]])

    return {
        "duplicates": duplicates, "conflicts": conflicts, "speed_edges": edges,
        "isolated_jumps": jumps, "multi_track": multi, "split_patterns": splits,
        "counts": {
            "rows": len(staged), "mmsis": len(by_mmsi),
            "duplicate_groups": len(duplicates),
            "duplicate_groups_in_conflict": sum(d["in_conflict_group"] for d in duplicates),
            "conflict_groups": len(conflicts),
            "positive_dt_pairs_evaluated": evaluated,
            "edges_exceeding_review_threshold":
                sum(e["status"] == "exceeds_review_threshold" for e in edges),
            "edges_clock_sensitive": sum(e["status"] == "clock_sensitive" for e in edges),
            "isolated_jumps": len(jumps), "episodes": n_episodes,
            "episodes_left_censored": left_edge, "episodes_right_censored": right_edge,
            "multi_track_records": len(multi), "split_patterns": len(splits),
            "persistent_candidates":
                sum(m["status"] == "persistent_multi_track_candidate" for m in multi)},
        "source_snapshots": sorted({o.snapshot for o in staged}),
        "detector": DETECTOR, "detector_version": DETECTOR_VERSION, "config_hash": chash,
        "window": ({"start": parsed[0][0], "end": parsed[0][1], "evaluated": True}
                   if parsed is not None else {"start": None, "end": None, "evaluated": False}),
        "params": {k: getattr(params, k) for k in params.__dataclass_fields__},
        "limitations": list(CHECK_LIMITATIONS),
    }


def _assign_tracks(steps, thr, tol):
    """Greedy, deterministic: closest reachable track first, else a new track."""
    tracks, label = [], {}
    for _, _, points in steps:
        for p in points:
            best = None
            for idx, tr in enumerate(tracks):
                last = tr[-1]
                speed = _lower_knots(_dist(last, p), p.t - last.t, tol)
                if speed <= thr and (best is None or speed < best[0]):
                    best = (speed, idx)
            if best is None:
                tracks.append([p])
                label[p] = len(tracks) - 1
            else:
                tracks[best[1]].append(p)
                label[p] = best[1]
    return tracks, label


def _split_record(mmsi, episodes, params, row_provenance, snapshot):
    """Censored record for multi-track patterns that episode gaps actually split apart.

    Tracks are assigned over the MMSI's whole run, ignoring episode gaps; tracks with at
    least ``clone_min_track_fixes`` fixes are substantial. Each **pair** of substantial
    tracks is judged on its own:

    - complete: some single episode supplies ``clone_min_track_fixes`` fixes from *both*
      tracks, so that pattern was fully observable inside the episode (and is reported,
      if at all, by that episode's multi-track record). The gap is not load-bearing for
      this pair, e.g. a compatible return visit attached from a later episode.
    - split: no single episode does, and the pair's fixes span more than one episode.

    Only split pairs are reported; a complete pair elsewhere in the MMSI's run never
    suppresses them. A track that already forms a complete pair is attributed to that
    pattern and is not re-paired across gaps (conservative: a split involving it is not
    reported). The record lists the tracks that belong to at least one split pair,
    the episodes those tracks span, and cross-gap jumps between those tracks' fixes. It
    binds the run's ``source_snapshot`` and source days. It is never a candidate and
    carries no switch or co-presence count.

    Returns ``(record, (t_first, t_last))`` -- the spanned episodes' first and last times,
    for the caller to flag ``left_censored``/``right_censored`` against a declared window --
    or ``None`` if no pair is split.
    """
    thr, tol = params.review_max_knots, params.clock_tolerance_s
    steps = [step for ep in episodes for step in ep]
    episode_of = {step[0]: i for i, ep in enumerate(episodes) for step in ep}
    tracks, label = _assign_tracks(steps, thr, tol)
    big = [i for i, tr in enumerate(tracks) if len(tr) >= params.clone_min_track_fixes]
    fixes = Counter((episode_of[p.t], i) for i in big for p in tracks[i])
    episodes_of = {i: {episode_of[p.t] for p in tracks[i]} for i in big}
    minimum = params.clone_min_track_fixes
    pairs = [(i, j) for x, i in enumerate(big) for j in big[x + 1:]]

    def complete(i, j):
        return any(fixes[(e, i)] >= minimum and fixes[(e, j)] >= minimum
                   for e in episodes_of[i] & episodes_of[j])

    # Tracks of a pattern already complete inside one episode belong to that pattern and
    # are not re-paired across gaps with unrelated tracks (conservative: a split involving
    # such a track is not reported).
    in_complete = {k for i, j in pairs if complete(i, j) for k in (i, j)}
    split_tracks = set()
    for i, j in pairs:
        if (i in in_complete or j in in_complete or
                len(episodes_of[i] | episodes_of[j]) < 2):
            continue
        split_tracks.update((i, j))
    if not split_tracks:
        return None
    reported = sorted(split_tracks)
    spanned = sorted(set().union(*(episodes_of[i] for i in reported)))
    jumps = 0
    for prev, nxt in zip(episodes, episodes[1:]):
        (_, _, last), (_, _, first) = prev[-1], nxt[0]
        if any(label[a] in split_tracks and label[b] in split_tracks and
               _lower_knots(_dist(a, b), b.t - a.t, tol) > thr for a in last for b in first):
            jumps += 1
    days = sorted({row_provenance[k] for i in reported for p in tracks[i] for k in p.row_keys})
    span = (episodes[spanned[0]][0][0], episodes[spanned[-1]][-1][0])
    return {
        "mmsi": mmsi, "status": "censored_by_episode_gap",
        "reason": "two or more substantial tracks reach clone_min_track_fixes only by "
                  "combining fixes from more than one episode; persistence across the gap "
                  "is not evaluated, so this is neither a candidate nor a negative",
        "source_snapshot": snapshot,
        "episodes_spanned": len(spanned), "episode_max_gap_s": params.episode_max_gap_s,
        "cross_gap_jumps": jumps,
        "source_days": [{"source_date": d, "source_sha256": h} for d, h in days],
        "tracks": [{"track": i, "n_fixes": len(tracks[i]), "start": tracks[i][0].time,
                    "end": tracks[i][-1].time, "n_episodes": len(episodes_of[i]),
                    "source_row_keys": [k for p in tracks[i] for k in p.row_keys]}
                   for i in reported],
    }, span


def _multi_track_record(mmsi, steps, tracks, label, params) -> dict:
    big = [i for i, tr in enumerate(tracks) if len(tr) >= params.clone_min_track_fixes]
    # Persistence is counted per second, never per flattened point: a second where
    # several substantial tracks report is co-presence; switches are changes between
    # seconds where exactly one substantial track reports.
    per_second = [{label[p] for p in points if label[p] in big} for _, _, points in steps]
    co_present = sum(1 for present in per_second if len(present) > 1)
    single = [next(iter(present)) for present in per_second if len(present) == 1]
    switches = sum(1 for a, b in zip(single, single[1:]) if a != b)
    pairs, max_sep = 0, 0.0
    for x, i in enumerate(big):
        for j in big[x + 1:]:
            other = tracks[j]
            times = [q.t for q in other]
            for a in tracks[i]:
                lo = bisect.bisect_left(times, a.t - params.clone_window_s)
                hi = bisect.bisect_right(times, a.t + params.clone_window_s)
                for b in other[lo:hi]:
                    if is_clone(a.lat, a.lon, a.t, b.lat, b.lon, b.t,
                                window_minutes=params.clone_window_s / 60.0,
                                min_sep_m=params.clone_min_sep_m):
                        pairs += 1
                        max_sep = max(max_sep, _dist(a, b))
    reasons = []
    if len(big) < 2:
        reasons.append("track_below_min_fixes")
    if (switches < params.clone_min_alternations and
            co_present < params.clone_min_alternations + 1):
        reasons.append("persistence_below_min")
    if pairs == 0:
        reasons.append("no_near_simultaneous_separation")
    return {
        "mmsi": mmsi,
        "status": "transient_multi_track" if reasons else "persistent_multi_track_candidate",
        "reasons": reasons, "track_switches": switches, "co_present_timestamps": co_present,
        "near_simultaneous_separated_pairs": pairs,
        "max_near_simultaneous_separation_m": max_sep if pairs else None,
        "tracks": [{"track": i, "n_fixes": len(tr), "start": tr[0].time, "end": tr[-1].time,
                    "source_row_keys": [k for p in tr for k in p.row_keys]}
                   for i, tr in enumerate(tracks)],
    }


def _normalise(value: str) -> str:
    return " ".join(value.split()).casefold()


def static_identity_report(bronze_rows, *, churn_enabled: bool,
                           churn_max_identities: int) -> dict:
    """Per-MMSI static field summary from GS-05 bronze rows, with provenance limits.

    Originals are kept verbatim; whitespace/case normalisation is for counting only.
    Missing values are counted separately and never become a new identity. Churn is
    ``not_evaluated`` while ``identity_churn_enabled`` is false; when enabled it counts
    distinct normalised vessel names and is still exploratory.
    """
    if type(churn_enabled) is not bool:
        raise ValueError("churn_enabled must be an explicit boolean")
    if type(churn_max_identities) is not int or churn_max_identities < 1:
        raise ValueError("churn_max_identities must be a positive integer")
    per = defaultdict(lambda: {f: {"original": Counter(), "normalized": set(),
                                   "missing": 0, "unusable": 0} for f in STATIC_FIELDS})
    n = 0
    for row in bronze_rows:
        if not isinstance(row, dict) or row.get("disposition") != "bronze" or "raw" not in row:
            raise ValueError("static_identity_report accepts GS-05 bronze rows only")
        n += 1
        raw = row["raw"]
        for f in STATIC_FIELDS:
            value, state = raw[f], classify(f, raw[f])
            slot = per[raw["mmsi"]][f]
            if state == "missing":
                slot["missing"] += 1
                continue
            slot["original"][value] += 1
            if state == "valid":
                slot["normalized"].add(_normalise(value))
            else:
                slot["unusable"] += 1
    vessels = {}
    for mmsi in sorted(per):
        fields = per[mmsi]
        entry = {f: {"original_values": dict(sorted(fields[f]["original"].items())),
                     "normalized_distinct": len(fields[f]["normalized"]),
                     "missing_reports": fields[f]["missing"],
                     "unusable_reports": fields[f]["unusable"]} for f in STATIC_FIELDS}
        identities = len(fields["vessel_name"]["normalized"])
        entry["identity_provenance"] = "provider_modified_possible"
        entry["normalized_identities"] = identities
        if not churn_enabled:
            entry["churn_status"] = "not_evaluated"
        else:
            entry["churn_status"] = ("exploratory_above_limit" if identities > churn_max_identities
                                     else "exploratory_within_limit")
        vessels[mmsi] = entry
    reason = ("identity_churn_enabled is false: provider-corrected fields need provenance "
              "review before any churn count" if not churn_enabled else
              "exploratory count of distinct normalized vessel_name values over the supplied "
              "rows; not a raw-broadcast churn rate")
    return {"vessels": vessels, "churn_reason": reason, "rows": n,
            "limitations": list(STATIC_LIMITATIONS)}


__all__ = ["CHECK_LIMITATIONS", "STATIC_LIMITATIONS", "IdentityParams", "params_from_config",
           "obs_from_position", "check_identity_evidence", "static_identity_report"]
