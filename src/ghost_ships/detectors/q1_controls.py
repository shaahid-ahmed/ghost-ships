"""GS-06 injected-omission controls on real traffic: detector-correctness tests, not recall.

A control takes a vessel that was reporting densely in the study region on the evaluation day,
removes every one of its receipts strictly inside a chosen window (its last report before the
window and first report after it stay), and checks what the detector makes of the silence it
just created. Each case is run under five controls (PLAN.md, T1 step 6):

- ``focal_only``: only the vessel's reports are removed. The gap must be recovered with exactly
  the injected endpoints; where peers and baseline are adequate it should be ``supported``.
- ``local_outage``: the vessel's reports AND every other receipt within the coverage radius of
  either endpoint during the window are removed (a simultaneous local outage). Never
  ``supported``; ``coverage_drop`` when the neighbourhood was normally busy.
- ``missing_day``: as ``focal_only``, but the evaluation day is not an available source day.
  Always ``unknown`` with ``ingestion_hole``.
- ``no_baseline``: as ``focal_only``, plus every nearby receipt on the earlier baseline days is
  removed. Always ``unknown`` with ``zero_baseline``.
- ``far_endpoints`` (separate cases: vessels that travelled more than the endpoint separation
  limit during the window). Always ``unknown`` with ``endpoints_far_apart``.

Results measure whether the detector recovers and classifies injected omissions; they are not
recall of deliberate AIS disabling and not real-world precision (PLAN.md section 7).

Exact subsets: a gap's classification depends only on the vessel's own heard points and on
other vessels' positioned receipts within ``coverage_radius_km`` of either endpoint (the same
``haversine_m`` test the detector applies). Each case therefore runs on the vessel's receipts
plus the receipts near the injected endpoints, through the oracle's own functions
(``_timeline``, ``_gaps_from_points``, ``_PeerIndex``, ``_classify``, ``_event``). Only the
injected gap is judged (the vessel's other gaps have other endpoints whose peers are not in the
subset). For every case the runner also classifies the injected gap against a peer index of ALL
loaded receipts and requires the identical status and evidence (``subset_exact``).
"""
from __future__ import annotations

import calendar
from collections import Counter, defaultdict
from dataclasses import dataclass, asdict
import math
import random

from ghost_ships.common.geo import haversine_m
from ghost_ships.detectors import coverage_gaps as cg

CONTROLS = ("focal_only", "local_outage", "missing_day", "no_baseline", "far_endpoints")
EXPECTATIONS = {
    "focal_only": "gap recovered with exactly the injected endpoints (coverage reported)",
    "local_outage": "gap recovered; never supported",
    "missing_day": "gap recovered; unknown with ingestion_hole",
    "no_baseline": "gap recovered; unknown with zero_baseline",
    "far_endpoints": "gap recovered; unknown with endpoints_far_apart",
}
CELL_DEG = 0.1  # coarse grid used only to find candidate neighbours before the exact distance test
SELECTION_RULE = ("one window per vessel on the evaluation day: both endpoints positioned, unconflicted and "
                  "inside the core box; first report more than gap_minutes after the start (at most 10 "
                  "minutes beyond); every original spacing inside at most 10 minutes; at least 5 heard "
                  "points removed; near = endpoints within the separation limit, far = beyond it; seeded")


@dataclass(frozen=True)
class Case:
    mmsi: str
    t_prev: int          # last kept report before the injected silence
    t_next: int          # first kept report after it
    removed: int         # heard points removed strictly inside (t_prev, t_next)
    separation_km: float
    kind: str            # "near" (separation within the limit) or "far"


def focal_events(receipts, focal: str, cfg: dict, *, window_start: int, window_end: int,
                 available_days, source_snapshot=None) -> list[dict]:
    """``coverage_gaps.detect`` restricted to one vessel's events, through the same functions.

    Other vessels' receipts only act as peers. Equal to the focal vessel's events from
    ``detect`` over the same receipts (tested).
    """
    p = cg._params(cfg)
    receipts = list(receipts)
    index = cg._PeerIndex(int(p["coverage_bin_minutes"] * 60))
    index.add(receipts)
    points = cg._timeline(r for r in receipts if r.mmsi == focal).get(focal, [])
    gaps, last = cg._gaps_from_points(focal, points, p["dark_gap_min_minutes"] * 60)
    open_points = {focal: last} if last is not None else {}
    return cg._finish(gaps, open_points, p, index, window_start, window_end, set(available_days),
                      source_snapshot)


class Neighbourhood:
    """Positioned receipts in a coarse lat/lon grid, so nearby peers are found without scanning
    every receipt for every case. The final membership test is the detector's own haversine."""

    def __init__(self, receipts):
        self.cells = defaultdict(list)
        for r in receipts:
            pos = r.position
            if pos is not None:
                self.cells[(math.floor(pos[0] / CELL_DEG), math.floor(pos[1] / CELL_DEG))].append(r)

    def near(self, centers, radius_m: float, exclude: str) -> list:
        out, seen = [], set()
        dlat = math.degrees(radius_m / 6_371_000) * 1.01 + 1e-9
        for lat, lon in centers:
            dlon = dlat / max(math.cos(math.radians(min(89.0, abs(lat) + dlat))), 1e-6)
            for i in range(math.floor((lat - dlat) / CELL_DEG), math.floor((lat + dlat) / CELL_DEG) + 1):
                for j in range(math.floor((lon - dlon) / CELL_DEG), math.floor((lon + dlon) / CELL_DEG) + 1):
                    for r in self.cells.get((i, j), ()):
                        if r.mmsi == exclude or id(r) in seen:
                            continue
                        pos = r.position
                        if any(haversine_m(pos[0], pos[1], c[0], c[1]) <= radius_m for c in centers):
                            seen.add(id(r))
                            out.append(r)
        return out


def select_cases(by_mmsi: dict, region, eval_day: str, cfg: dict, *, near: int, far: int,
                 gap_minutes: float, seed: int, max_spacing_s: int = 600, slack_s: int = 600,
                 min_removed: int = 5) -> list[Case]:
    """Choose injection windows on vessels that were reporting densely in the core region.

    A window starts at a positioned, unconflicted report inside the core box and ends at the
    first report more than ``gap_minutes`` later (at most ``slack_s`` beyond it), also positioned
    and inside the core box, on the evaluation day. Every original spacing inside the window is
    at most ``max_spacing_s``, so no gap existed there before the injection, and at least
    ``min_removed`` heard points are removed. ``near`` cases have endpoints within the separation
    limit, ``far`` cases beyond it. One window per vessel; choices are seeded and reproducible.
    """
    p = cg._params(cfg)
    day0 = day_start(eval_day)
    day1 = day0 + 86400
    target = gap_minutes * 60
    if not p["dark_gap_min_minutes"] * 60 < target <= p["dark_gap_max_review_hours"] * 3600 - slack_s:
        raise ValueError("gap_minutes must make a reviewable gap (above the minimum, below the maximum)")
    limit_km = p["coverage_max_endpoint_separation_km"]
    rng = random.Random(seed)
    pools = {"near": [], "far": []}
    for mmsi in sorted(by_mmsi):
        points = [pt for pt in cg._timeline(by_mmsi[mmsi]).get(mmsi, []) if day0 <= pt[0] < day1]
        options = {"near": [], "far": []}
        # bad[k]: spacings > max_spacing_s among points[0..k]; a window i..j is clean if equal ends
        bad = [0]
        for k in range(1, len(points)):
            bad.append(bad[-1] + (points[k][0] - points[k - 1][0] > max_spacing_s))
        j = 0
        for i, (t_i, pos_i, conf_i) in enumerate(points):
            if pos_i is None or conf_i or not region.in_core(*pos_i):
                continue
            j = max(j, i + 1)
            while j < len(points) and points[j][0] - t_i <= target:
                j += 1
            if j >= len(points):
                break
            t_j, pos_j, conf_j = points[j]
            if (t_j - t_i > target + slack_s or pos_j is None or conf_j or not region.in_core(*pos_j)
                    or j - i - 1 < min_removed
                    or bad[j] != bad[i]):
                continue
            sep = haversine_m(pos_i[0], pos_i[1], pos_j[0], pos_j[1]) / 1000
            kind = "near" if sep <= limit_km else "far"
            options[kind].append(Case(mmsi, t_i, t_j, j - i - 1, round(sep, 3), kind))
        for kind, found in options.items():
            if found:
                pools[kind].append(rng.choice(found))
    chosen, used = [], set()
    for kind, want in (("far", far), ("near", near)):  # far cases are rarer: pick them first
        pool = pools[kind][:]
        rng.shuffle(pool)
        for case in pool:
            if sum(c.kind == kind for c in chosen) >= want:
                break
            if case.mmsi not in used:
                used.add(case.mmsi)
                chosen.append(case)
    return sorted(chosen, key=lambda c: (c.kind, c.mmsi))


def day_start(day: str) -> int:
    y, m, d = map(int, day.split("-"))
    return calendar.timegm((y, m, d, 0, 0, 0))


def injected_points(focal_kept, case: Case):
    """The heard points (t, position, conflict) that bound the injected silence."""
    points = {pt[0]: pt for pt in cg._timeline(focal_kept).get(case.mmsi, [])}
    return points[case.t_prev], points[case.t_next]


def control_inputs(case: Case, control: str, focal_receipts, nearby, *, eval_day_start: int,
                   available_days):
    """Receipts and available days for one control of one case (inputs are never modified)."""
    if control not in CONTROLS:
        raise ValueError(f"unknown control {control!r}")
    inside = lambda r: case.t_prev < r.t < case.t_next
    focal = [r for r in focal_receipts if not inside(r)]
    peers = list(nearby)
    days = set(available_days)
    if control == "local_outage":
        peers = [r for r in peers if not inside(r)]
    elif control == "missing_day":
        days.discard(cg._day(case.t_prev))
    elif control == "no_baseline":
        peers = [r for r in peers if r.t >= eval_day_start]
    return focal + peers, days


def find_event(events: list[dict], case: Case) -> dict | None:
    """The final event that starts at the injected gap's first endpoint, if any."""
    for e in events:
        if (e["status"] == "final" and e["participants"] == [case.mmsi]
                and e["window_start"] == cg._iso(case.t_prev)):
            return e
    return None


def outcome(events: list[dict], case: Case) -> dict:
    """The injected gap's result: recovered with exactly the injected endpoints, and its class."""
    e = find_event(events, case)
    if e is None:
        return {"recovered_exact": False, "coverage_status": None, "reasons": [],
                "observed_mean_peers": None, "baseline_mean_peers": None, "supported_fraction": None}
    ev = e["evidence"]
    return {"recovered_exact": e["window_end"] == cg._iso(case.t_next),
            "coverage_status": e["coverage_status"], "reasons": list(ev.get("reasons", [])),
            "observed_mean_peers": ev.get("observed_mean_peers"),
            "baseline_mean_peers": ev.get("baseline_mean_peers"),
            "supported_fraction": ev.get("supported_fraction")}


def passes(control: str, result: dict) -> bool:
    """Whether one case's outcome meets its control's expectation."""
    if not result["recovered_exact"]:
        return False
    status, reasons = result["coverage_status"], result["reasons"]
    if control == "focal_only":
        return status in cg.COVERAGE_STATES
    if control == "local_outage":
        return status != "supported"
    if control == "missing_day":
        return status == "unknown" and "ingestion_hole" in reasons
    if control == "no_baseline":
        return status == "unknown" and "zero_baseline" in reasons
    if control == "far_endpoints":
        return status == "unknown" and "endpoints_far_apart" in reasons
    raise ValueError(control)


def summarize(rows: list[dict]) -> dict:
    """Aggregate per-control results (no vessel identifiers)."""
    out = {}
    for control in CONTROLS:
        mine = [r for r in rows if r["control"] == control]
        out[control] = {
            "expectation": EXPECTATIONS[control], "cases": len(mine),
            "recovered_exact": sum(r["recovered_exact"] for r in mine),
            "passed": sum(r["passed"] for r in mine),
            "all_passed": bool(mine) and all(r["passed"] for r in mine),
            "by_coverage": dict(sorted(Counter(str(r["coverage_status"]) for r in mine).items())),
            "by_reason": dict(sorted(Counter(x for r in mine for x in r["reasons"]).items())),
        }
    focal = {r["case"]: r for r in rows if r["control"] == "focal_only"}
    outage = {r["case"]: r for r in rows if r["control"] == "local_outage"}
    supported = [k for k, r in focal.items() if r["coverage_status"] == "supported"]
    out["contrast"] = {
        "focal_only_supported": len(supported),
        "of_those_not_supported_under_local_outage": sum(
            outage[k]["coverage_status"] != "supported" for k in supported if k in outage),
        "of_those_coverage_drop_under_local_outage": sum(
            outage[k]["coverage_status"] == "coverage_drop" for k in supported if k in outage),
    }
    return out


def case_record(case: Case) -> dict:
    return asdict(case)


def run_controls(receipts, cfg: dict, region, *, eval_day: str, window_start: int, window_end: int,
                 available_days, near: int, far: int, gap_minutes: float, seed: int,
                 source_snapshot=None) -> tuple[list[Case], list[dict]]:
    """Select cases, run every control, and check each injected gap against the full peer index.

    Returns the cases (with vessel identifiers: keep private) and one row per (case, control).
    """
    p = cg._params(cfg)
    receipts = list(receipts)
    by_mmsi = defaultdict(list)
    for r in receipts:
        by_mmsi[r.mmsi].append(r)
    cases = select_cases(by_mmsi, region, eval_day, cfg, near=near, far=far,
                         gap_minutes=gap_minutes, seed=seed)
    full_index = cg._PeerIndex(int(p["coverage_bin_minutes"] * 60))
    full_index.add(receipts)  # the focal vessel itself never counts as its own peer
    hood = Neighbourhood(receipts)
    radius_m = p["coverage_radius_km"] * 1000
    days = set(available_days)
    rows = []
    for n, case in enumerate(cases):
        focal = by_mmsi[case.mmsi]
        prev, nxt = injected_points(focal, case)
        nearby = hood.near((prev[1], nxt[1]), radius_m, exclude=case.mmsi)
        controls = ("far_endpoints",) if case.kind == "far" else CONTROLS[:4]
        for control in controls:
            inputs, control_days = control_inputs(case, control, focal, nearby,
                                                  eval_day_start=day_start(eval_day), available_days=days)
            events = focal_events(inputs, case.mmsi, cfg, window_start=window_start, window_end=window_end,
                                  available_days=control_days, source_snapshot=source_snapshot)
            result = outcome(events, case)
            row = {"case": n, "kind": case.kind, "control": control,
                   "duration_minutes": (case.t_next - case.t_prev) / 60,
                   "separation_km": case.separation_km, "removed_points": case.removed, **result}
            row["passed"] = passes(control, result)
            if control in ("focal_only", "far_endpoints"):
                # the same gap classified against ALL loaded receipts must give the same answer
                kept = [r for r in focal if not case.t_prev < r.t < case.t_next]
                status, evidence = cg._classify(case.mmsi, *injected_points(kept, case), p, full_index,
                                                window_start, window_end, days)
                event = find_event(events, case)
                row["subset_exact"] = (event is not None and event["coverage_status"] == status
                                       and event["evidence"] == evidence)
            rows.append(row)
    return cases, rows
