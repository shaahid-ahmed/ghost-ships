"""GS-06 injected-omission controls on real traffic: detector-correctness tests, not recall.

A control takes a vessel that was reporting densely in the study region on the evaluation day,
removes every one of its receipts strictly inside a chosen window (its last report before the
window and first report after it stay), and checks what the detector makes of the silence it
just created. Each case is run under five controls (PLAN.md, T1 step 6):

- ``focal_only``: only the vessel's reports are removed. The gap must be recovered with exactly
  the injected endpoints, and its class must equal the class predicted by ``reference_coverage``
  (an independent restatement of the coverage rule, below). A case predicted ``supported`` is
  *adequately covered*; any other prediction (for example ``unknown`` with ``sparse_peers``) is
  kept and reported explicitly, never dropped.
- ``local_outage``: the vessel's reports AND every other receipt within the coverage radius of
  either endpoint during the window are removed (a simultaneous local outage). Never
  ``supported``, and equal to the reference prediction; for an adequately covered case that is
  ``coverage_drop``.
- ``missing_day``: as ``focal_only``, but the evaluation day is not an available source day.
  Always ``unknown`` with ``ingestion_hole``.
- ``no_baseline``: as ``focal_only``, plus every nearby receipt on the earlier baseline days is
  removed. Always ``unknown`` with ``zero_baseline``.
- ``far_endpoints`` (separate cases: vessels that travelled more than the endpoint separation
  limit during the window). Always ``unknown`` with ``endpoints_far_apart``.

Acceptance (``verdict``) needs all of: the requested number of near and far cases (a shortfall
is ``incomplete``, never a pass); every control met for every case; every subset check exact;
and a positive contrast: at least one adequately covered case, and every adequately covered case
``supported`` under ``focal_only`` and ``coverage_drop`` under ``local_outage``. A detector that
answers ``unknown`` for everything therefore fails (tested).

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
import time

from ghost_ships.common.geo import haversine_m
from ghost_ships.detectors import coverage_gaps as cg

CONTROLS = ("focal_only", "local_outage", "missing_day", "no_baseline", "far_endpoints")
EXPECTATIONS = {
    "focal_only": "gap recovered with exactly the injected endpoints; class equals the reference prediction",
    "local_outage": "gap recovered; never supported; class equals the reference prediction",
    "missing_day": "gap recovered; unknown with ingestion_hole",
    "no_baseline": "gap recovered; unknown with zero_baseline",
    "far_endpoints": "gap recovered; unknown with endpoints_far_apart",
}
REFERENCE_CONTROLS = ("focal_only", "local_outage")
CELL_DEG = 0.1  # coarse grid used only to find candidate neighbours before the exact distance test
WEEK = 7 * 86400
SELECTION_RULE = ("one window per vessel on the evaluation day: both endpoints positioned, unconflicted and "
                  "inside the core box; first report more than gap_minutes after the start (at most 10 "
                  "minutes beyond); every original spacing inside at most 10 minutes; at least 5 heard "
                  "points removed; near = endpoints within the separation limit, far = beyond it; far "
                  "cases drawn first, one vessel is never used twice; seeded")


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
                 min_removed: int = 5, stats: dict | None = None) -> list[Case]:
    """Choose injection windows on vessels that were reporting densely in the core region.

    A window starts at a positioned, unconflicted report inside the core box and ends at the
    first report more than ``gap_minutes`` later (at most ``slack_s`` beyond it), also positioned
    and inside the core box, on the evaluation day. Every original spacing inside the window is
    at most ``max_spacing_s``, so no gap existed there before the injection, and at least
    ``min_removed`` heard points are removed. ``near`` cases have endpoints within the separation
    limit, ``far`` cases beyond it. One window per vessel; choices are seeded and reproducible.

    ``near`` and ``far`` are targets, not ceilings that may silently go unmet: if ``stats`` is
    given it receives the requested, eligible, selected and excluded counts per kind and
    ``complete`` (both targets met). ``verdict`` treats an incomplete selection as incomplete.
    """
    if near < 0 or far < 0:
        raise ValueError("near and far must be non-negative")
    p = cg._params(cfg)
    day0 = day_start(eval_day)
    day1 = day0 + 86400
    target = gap_minutes * 60
    if not p["dark_gap_min_minutes"] * 60 < target <= p["dark_gap_max_review_hours"] * 3600 - slack_s:
        raise ValueError("gap_minutes must make a reviewable gap (above the minimum, below the maximum)")
    limit_km = p["coverage_max_endpoint_separation_km"]
    rng = random.Random(seed)
    pools = {"near": [], "far": []}
    windows = {"near": 0, "far": 0}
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
            windows[kind] += len(found)
            if found:
                pools[kind].append(rng.choice(found))
    chosen, used = [], set()
    excluded = {"near": {"vessel_used_for_other_kind": 0, "over_target": 0},
                "far": {"vessel_used_for_other_kind": 0, "over_target": 0}}
    for kind, want in (("far", far), ("near", near)):  # far cases are rarer: pick them first
        pool = pools[kind][:]
        rng.shuffle(pool)
        for case in pool:
            if case.mmsi in used:
                excluded[kind]["vessel_used_for_other_kind"] += 1
            elif sum(c.kind == kind for c in chosen) >= want:
                excluded[kind]["over_target"] += 1
            else:
                used.add(case.mmsi)
                chosen.append(case)
    chosen.sort(key=lambda c: (c.kind, c.mmsi))
    if stats is not None:
        requested = {"near": near, "far": far}
        selected = {k: sum(c.kind == k for c in chosen) for k in ("near", "far")}
        stats.clear()
        stats.update({
            "requested": requested,
            "vessels_scanned": len(by_mmsi),
            "eligible_windows": windows,
            "eligible_vessels": {k: len(pools[k]) for k in ("near", "far")},
            "selected": selected,
            "excluded": excluded,
            "shortfall": {k: requested[k] - selected[k] for k in ("near", "far")},
            "complete": all(selected[k] == requested[k] for k in ("near", "far")),
        })
    return chosen


def day_start(day: str) -> int:
    y, m, d = map(int, day.split("-"))
    return calendar.timegm((y, m, d, 0, 0, 0))


def _utc_day(t: int) -> str:
    return time.strftime("%Y-%m-%d", time.gmtime(t))


def injected_points(focal_kept, case: Case):
    """The heard points (t, position, conflict) that bound the injected silence."""
    points = {pt[0]: pt for pt in cg._timeline(focal_kept).get(case.mmsi, [])}
    return points[case.t_prev], points[case.t_next]


def reference_coverage(case: Case, a, b, receipts, p: dict, *, window_start: int, window_end: int,
                       available_days) -> tuple[str, list[str]]:
    """Predict the injected gap's coverage class straight from the receipts.

    A second, deliberately plain statement of the rule in PLAN.md section 5 for a positioned,
    unconflicted gap shorter than the review limit (every injected case is one). It shares only
    the parsed thresholds and ``haversine_m`` with the detector: no ``_PeerIndex``, bin helper,
    baseline helper or ``decide_coverage``. For each coverage bin touching the open silence
    (t_prev, t_next) it counts the distinct other vessels heard strictly inside the silence within
    the radius of endpoint ``a`` and of endpoint ``b`` and keeps the smaller count; the same
    silence shifted back 1..N whole weeks gives the baseline when it lies inside the analysis
    window on available days. Returns (status, reasons).
    """
    bin_s = int(p["coverage_bin_minutes"] * 60)
    radius = p["coverage_radius_km"] * 1000
    t0, t1 = case.t_prev, case.t_next
    days = set(available_days)
    reasons = []
    d = t0 - t0 % 86400
    while d <= t1:
        if _utc_day(d) not in days:
            reasons.append("ingestion_hole")
            break
        d += 86400
    if haversine_m(a[0], a[1], b[0], b[1]) / 1000 > p["coverage_max_endpoint_separation_km"]:
        reasons.append("endpoints_far_apart")
    first = t0 // bin_s
    bins = []
    while first * bin_s < t1:  # bin [s, s + bin_s) meets (t0, t1) iff s < t1 and s + bin_s > t0
        if (first + 1) * bin_s > t0:
            bins.append(first)
        first += 1
    others = [r for r in receipts if r.mmsi != case.mmsi and r.position is not None]

    def counts(shift: int) -> list[int]:
        near_a, near_b = defaultdict(set), defaultdict(set)
        for r in others:
            if not t0 - shift < r.t < t1 - shift:
                continue
            k = int(r.t) // bin_s
            lat, lon = r.position
            if haversine_m(lat, lon, a[0], a[1]) <= radius:
                near_a[k].add(r.mmsi)
            if haversine_m(lat, lon, b[0], b[1]) <= radius:
                near_b[k].add(r.mmsi)
        return [min(len(near_a[x - shift // bin_s]), len(near_b[x - shift // bin_s])) for x in bins]

    observed = counts(0)
    supported_fraction = sum(c >= p["coverage_min_distinct_peers"] for c in observed) / len(observed)
    weekly = []
    for week in range(1, int(p["coverage_baseline_days"]) // 7 + 1):
        lo, hi = bins[0] * bin_s - week * WEEK, (bins[-1] + 1) * bin_s - week * WEEK
        if lo < window_start or hi > window_end:
            continue
        day = lo - lo % 86400
        ok = True
        while day < hi:
            ok = ok and _utc_day(day) in days
            day += 86400
        if ok:
            weekly.append(sum(counts(week * WEEK)) / len(bins))
    base = None
    if len(weekly) < p["coverage_min_baseline_windows"]:
        reasons.append("insufficient_baseline")
    else:
        base = sum(weekly) / len(weekly)
        if base == 0:
            reasons.append("zero_baseline")
    if reasons:
        return "unknown", reasons
    if sum(observed) / len(observed) / base < p["coverage_min_baseline_ratio"]:
        return "coverage_drop", []
    if supported_fraction >= p["coverage_min_supported_fraction"]:
        return "supported", []
    return "unknown", ["sparse_peers"]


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


def passes(control: str, result: dict, expected: tuple[str, list[str]] | None = None) -> bool:
    """Whether one case's outcome meets its control's expectation.

    ``focal_only`` and ``local_outage`` are judged against ``expected``, the reference prediction
    (status, reasons): the status must be equal and so must the set of reasons.
    """
    if not result["recovered_exact"]:
        return False
    status, reasons = result["coverage_status"], result["reasons"]
    if control in REFERENCE_CONTROLS:
        if expected is None:
            raise ValueError(f"{control} needs the reference prediction")
        if control == "local_outage" and status == "supported":
            return False
        return status == expected[0] and set(reasons) == set(expected[1])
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
        if control in REFERENCE_CONTROLS:
            out[control]["expected_by_coverage"] = dict(sorted(
                Counter(str(r["expected_status"]) for r in mine).items()))
    focal = {r["case"]: r for r in rows if r["control"] == "focal_only"}
    outage = {r["case"]: r for r in rows if r["control"] == "local_outage"}
    adequate = sorted(k for k, r in focal.items() if r["expected_status"] == "supported")
    flipped = [k for k in adequate if focal[k]["coverage_status"] == "supported"
               and k in outage and outage[k]["coverage_status"] == "coverage_drop"]
    others = [r for k, r in focal.items() if r["expected_status"] != "supported"]
    out["contrast"] = {
        "rule": "adequately covered = reference predicts supported under focal_only; each must be "
                "supported under focal_only and coverage_drop under local_outage",
        "adequately_covered": len(adequate),
        "supported_then_coverage_drop": len(flipped),
        "holds": bool(adequate) and len(flipped) == len(adequate),
        "not_adequately_covered": {
            "cases": len(others),
            "expected_by_coverage": dict(sorted(Counter(r["expected_status"] for r in others).items())),
            "expected_by_reason": dict(sorted(Counter(x for r in others for x in r["expected_reasons"]).items())),
            "matched_by_detector": sum(r["passed"] for r in others),
        },
    }
    return out


def verdict(selection: dict, summary: dict, subset_exact: list[bool]) -> dict:
    """``passed`` only with the full requested selection, every control met, every subset check
    exact and a positive contrast; ``incomplete`` whenever the selection fell short (whatever
    else happened); otherwise ``failed``. Lists every reason."""
    problems = []
    for kind, missing in selection["shortfall"].items():
        if missing:
            problems.append(f"selected {selection['selected'][kind]} of {selection['requested'][kind]} {kind} cases")
    for control in CONTROLS:
        s = summary[control]
        if not s["cases"]:
            problems.append(f"{control}: no cases")
        elif not s["all_passed"]:
            problems.append(f"{control}: {s['passed']} of {s['cases']} met the expectation")
    if not subset_exact:
        problems.append("no subset checks ran")
    elif not all(subset_exact):
        problems.append(f"subset_exact: {sum(subset_exact)} of {len(subset_exact)} identical")
    c = summary["contrast"]
    if not c["adequately_covered"]:
        problems.append("contrast: no adequately covered case was selected")
    elif not c["holds"]:
        problems.append(f"contrast: {c['supported_then_coverage_drop']} of {c['adequately_covered']} "
                        "adequately covered cases went supported -> coverage_drop")
    status = "incomplete" if not selection["complete"] else ("failed" if problems else "passed")
    return {"status": status, "ok": status == "passed", "problems": problems}


def case_record(case: Case) -> dict:
    return asdict(case)


def run_controls(receipts, cfg: dict, region, *, eval_day: str, window_start: int, window_end: int,
                 available_days, near: int, far: int, gap_minutes: float, seed: int,
                 source_snapshot=None) -> tuple[list[Case], list[dict], dict]:
    """Select cases, run every control, and check each injected gap against the full peer index.

    Returns the cases (with vessel identifiers: keep private), one row per (case, control), and
    the selection counts from ``select_cases``.
    """
    p = cg._params(cfg)
    receipts = list(receipts)
    by_mmsi = defaultdict(list)
    for r in receipts:
        by_mmsi[r.mmsi].append(r)
    selection = {}
    cases = select_cases(by_mmsi, region, eval_day, cfg, near=near, far=far,
                         gap_minutes=gap_minutes, seed=seed, stats=selection)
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
            expected = None
            if control in REFERENCE_CONTROLS:
                expected = reference_coverage(case, prev[1], nxt[1], inputs, p, window_start=window_start,
                                              window_end=window_end, available_days=control_days)
                row["expected_status"], row["expected_reasons"] = expected[0], list(expected[1])
            row["passed"] = passes(control, result, expected)
            if control in ("focal_only", "far_endpoints"):
                # the same gap classified against ALL loaded receipts must give the same answer
                kept = [r for r in focal if not case.t_prev < r.t < case.t_next]
                status, evidence = cg._classify(case.mmsi, *injected_points(kept, case), p, full_index,
                                                window_start, window_end, days)
                event = find_event(events, case)
                row["subset_exact"] = (event is not None and event["coverage_status"] == status
                                       and event["evidence"] == evidence)
            rows.append(row)
    return cases, rows, selection
