"""GS-07: run the close-pair reference over one UTC day of positions, in contiguous windows.

Pure Python over ``close_pairs.Fix`` values; the Spark reader in ``close_pairs_silver``
produces them from a persisted GS-05 ``silver/positions`` day. Nothing here reads files.

* ``selection_box`` widens a study region by the contact radius, so a pair with one fix just
  outside the region is still seen; ``summarize`` reports which segments touch the core.
* ``sog_eligible`` is the speed rule a reader may apply before collecting rows. It equals
  ``close_pairs.screen_fixes`` eligibility exactly (tested), so prefiltering cannot change a
  result: unknown speed (missing, NaN or infinite) is kept, known-fast and negative are not.
* ``run_day`` feeds contiguous half-open windows through ``extract_window`` with its carry
  state; segments still open at the end of the day are returned as ``open``, never dropped.
  The window length is an execution choice and does not change the result (tested).
* ``parity_window`` compares the bucketed covering with an independent O(n^2) oracle on a
  bounded window of real fixes, and fails closed rather than sampling a large window.
* ``day_parity`` checks a whole ``run_day`` result: every contact held in its segments
  against a time-sweep oracle over all fixes, which uses no spatial grid, windows or carry.
  It catches missing, invented and double-counted contacts, including at window boundaries.

Every segment is a candidate for review: proximity and slow speed only, port context
``unknown``. Nothing here says what two vessels were doing.
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
import itertools
import math
from statistics import median

from ghost_ships.common.geo import EARTH_M, haversine_m
from ghost_ships.detectors import close_pairs as cp

DAY_S = 86400
STATUSES = ("candidate", "below_min_span", "unknown", "open")


def selection_box(region, p: cp.ClosePairParams) -> dict:
    """Region widened by the contact radius (conservative in longitude at the poleward edge)."""
    dlat = math.degrees(p.max_meters / EARTH_M)
    poleward = min(89.0, max(abs(region.south), abs(region.north)) + dlat)
    dlon = dlat / math.cos(math.radians(poleward))
    return {"south": region.south - dlat, "north": region.north + dlat,
            "west": region.west - dlon, "east": region.east + dlon}


def core_box(region) -> dict:
    return {"south": region.south, "north": region.north, "west": region.west, "east": region.east}


def in_box(box: dict, lat: float, lon: float) -> bool:
    return box["south"] <= lat <= box["north"] and box["west"] <= lon <= box["east"]


def sog_eligible(sog, max_knots: float) -> bool:
    """Mirror of ``screen_fixes``: unknown speed is kept, known speed must be in [0, max]."""
    if sog is None or not math.isfinite(sog):
        return True
    return 0 <= sog <= max_knots


def run_day(fixes, p: cp.ClosePairParams, day_start: int, *, window_s: int) -> dict:
    if type(window_s) is not int or window_s <= 0:
        raise ValueError("window_s must be a positive integer number of seconds")
    day_end = day_start + DAY_S
    windows: dict[int, list] = {}
    for f in fixes:
        if not (day_start <= f.t < day_end):
            raise ValueError(f"fix {f.row_id!r} at t={f.t} is outside the day "
                             f"[{day_start}, {day_end})")
        windows.setdefault(int((f.t - day_start) // window_s), []).append(f)
    segments, profiles, audit = [], [], Counter()
    carry, start, i = None, day_start, 0
    while start < day_end:
        end = min(start + window_s, day_end)
        closed, carry, profile, rows = cp.extract_window(windows.get(i, ()), p, start, end, carry)
        segments.extend(closed)
        profiles.append(profile)
        audit.update(reason for _, reason in rows)
        start, i = end, i + 1
    segments.extend(carry.open_segments)  # right-censored at the end of the day
    return {"segments": segments, "profiles": profiles, "audit": dict(audit),
            "max_bucket_size": max((pr["max_bucket_size"] for pr in profiles), default=0)}


def _bucketed(fixes, p) -> set:
    eligible, _ = cp.screen_fixes(fixes, p)
    contacts, _ = cp.exact_contacts(eligible, p)
    return {frozenset((c.row_a, c.row_b)) for c in contacts}


def _brute(fixes, p) -> set:
    eligible, _ = cp.screen_fixes(fixes, p)
    out = set()
    for a, b in itertools.combinations(eligible, 2):
        if (a.mmsi != b.mmsi and abs(a.t - b.t) <= p.time_tolerance_s
                and haversine_m(a.lat, a.lon, b.lat, b.lon) <= p.max_meters):
            out.add(frozenset((a.row_id, b.row_id)))
    return out


def parity_window(fixes, p: cp.ClosePairParams, start: float, end: float, *, max_fixes: int) -> dict:
    """Bucketed contacts vs an independent all-pairs oracle on fixes in [start, end)."""
    window = [f for f in fixes if start <= f.t < end]
    if len(window) > max_fixes:
        raise ValueError(f"parity window holds {len(window)} fixes > max_fixes {max_fixes}; "
                         "choose a shorter window rather than sampling")
    got, want = _bucketed(window, p), _brute(window, p)
    return {"window_start": start, "window_end": end, "n_fixes": len(window),
            "bucketed_contacts": len(got), "brute_force_contacts": len(want),
            "missing": len(want - got), "extra": len(got - want), "equal": got == want}


def _sweep(fixes, p) -> tuple[set, int]:
    """All contacts by a time-ordered sweep: no spatial grid, no time bins, no windows.

    After ``screen_fixes``, every pair whose report times differ by at most the tolerance gets
    the same exact test as ``_brute``. Sorting by time only skips pairs that fail
    ``|dt| <= tolerance``, so the result equals all-pairs (tested). Returns
    (contacts, pair_checks)."""
    eligible, _ = cp.screen_fixes(fixes, p)
    eligible.sort(key=lambda f: f.t)
    out, checks, n = set(), 0, len(eligible)
    for i, a in enumerate(eligible):
        j = i + 1
        while j < n and eligible[j].t - a.t <= p.time_tolerance_s:
            b = eligible[j]
            checks += 1
            if a.mmsi != b.mmsi and haversine_m(a.lat, a.lon, b.lat, b.lon) <= p.max_meters:
                out.add(frozenset((a.row_id, b.row_id)))
            j += 1
    return out, checks


def day_parity(run: dict, fixes, p: cp.ClosePairParams) -> dict:
    """Whole-day check of ``run_day``: the contacts in its segments vs ``_sweep`` over all fixes.

    This tests everything between a fix and a segment (covering, window carry and stitching),
    not just the covering. Equal means: no contact missing or invented, none counted twice,
    and the per-window profiles count the same number of contacts as the segments hold."""
    held = [frozenset(_rows(pair)) for s in run["segments"] for pair in s.contact_rows]
    got = set(held)
    want, checks = _sweep(fixes, p)
    profile_contacts = sum(pr["exact_contacts"] for pr in run["profiles"])
    missing, extra, duplicates = len(want - got), len(got - want), len(held) - len(got)
    return {"scope": "whole_day", "n_fixes": len(fixes), "pair_checks": checks,
            "oracle_contacts": len(want), "segment_contacts": len(got),
            "profile_contacts": profile_contacts, "missing": missing, "extra": extra,
            "duplicates": duplicates,
            "equal": (missing, extra, duplicates) == (0, 0, 0) and profile_contacts == len(held)}


def busiest_window(fixes, day_start: int, length_s: int) -> int:
    """Start of the fixed-grid window with the most fixes (earliest on ties)."""
    counts = Counter(int((f.t - day_start) // length_s) for f in fixes)
    if not counts:
        return day_start
    best = min(counts, key=lambda k: (-counts[k], k))
    return day_start + best * length_s


def _iso(t: float) -> str:
    return datetime.fromtimestamp(t, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _rows(pair):
    """A segment's contact_rows entries are (row_a, row_b) pairs."""
    return pair if isinstance(pair, tuple) else (pair,)


def summarize(run: dict, fixes, core: dict) -> dict:
    """Identifier-free counts for a committed receipt (no MMSIs, row keys or positions)."""
    where = {f.row_id: (f.lat, f.lon) for f in fixes}
    segs = run["segments"]
    status = Counter(s.status for s in segs)
    reasons = Counter(r for s in segs for r in s.unknown_reasons)
    touching = sum(any(in_box(core, *where[r]) for pair in s.contact_rows for r in _rows(pair)
                       if r in where) for s in segs)
    spans = sorted(s.supported_span_s / 3600 for s in segs if s.status == "candidate")
    profiles = run["profiles"]
    return {
        "fixes": len(fixes),
        "vessels": len({f.mmsi for f in fixes}),
        "segments": len(segs),
        "segments_by_status": {k: status.get(k, 0) for k in STATUSES},
        "segments_by_evidence": dict(sorted(Counter(s.evidence for s in segs).items())),
        "unknown_reasons": dict(sorted(reasons.items())),
        "segments_touching_core": touching,
        "candidate_supported_hours": ({"min": round(spans[0], 3), "median": round(median(spans), 3),
                                       "max": round(spans[-1], 3)} if spans else None),
        "audit": dict(sorted(run["audit"].items())),
        "windows": len(profiles),
        "max_bucket_size": run["max_bucket_size"],
        "comparisons": sum(pr["comparisons"] for pr in profiles),
        "candidate_pairs": sum(pr["candidate_pairs"] for pr in profiles),
        "exact_contacts": sum(pr["exact_contacts"] for pr in profiles),
        "port_context": "unknown",
    }


def segment_record(s: cp.Segment) -> dict:
    """One segment with vessel identifiers, for a private (git-ignored / HDFS) events file."""
    return {
        "participants": [s.mmsi_a, s.mmsi_b], "status": s.status, "evidence": s.evidence,
        "unknown_reasons": list(s.unknown_reasons), "window_start": _iso(s.start),
        "window_end": _iso(s.end), "supported_start": _iso(s.supported_start),
        "supported_end": _iso(s.supported_end), "supported_hours": round(s.supported_span_s / 3600, 4),
        "n_contacts": s.n_contacts, "min_dist_m": round(s.min_dist_m, 1),
        "max_dist_m": round(s.max_dist_m, 1), "max_gap_s": s.max_gap_s,
        "port_context": s.port_context, "contact_rows": [list(r) if isinstance(r, tuple) else r
                                                         for r in s.contact_rows],
    }
