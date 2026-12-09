"""GS-06 injected-omission controls: selection, exact subsets and expected outcomes. No Spark.

Synthetic NY Bight traffic: a densely reporting vessel at anchor, eight peers around it on the
evaluation day and on four same-weekday baseline days, and one vessel steaming across the core
box. The controls must recover every injected gap exactly, call the anchored vessel's silence
supported, and never call it supported when its neighbourhood went quiet too, when the day is
not an available source, or when there is no baseline; the steaming vessel's gap is unknown.
"""
from __future__ import annotations

from collections import Counter
import json
from pathlib import Path
import sys
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.detectors import coverage_gaps as cg  # noqa: E402
from ghost_ships.detectors import q1_controls as qc  # noqa: E402
from ghost_ships.detectors import q1_pilot as q1  # noqa: E402
from ghost_ships.detectors.coverage_gaps import Receipt  # noqa: E402

EVAL = "2024-02-05"
BASELINE = ["2024-01-08", "2024-01-15", "2024-01-22", "2024-01-29"]
DAYS = set([EVAL, *BASELINE])
REGION = q1.Region("ny_bight", **q1.REGIONS["ny_bight"], margin_km=10.0)
CFG = q1.load_thresholds(ROOT / "configs/config.yaml")
WINDOW = (qc.day_start(BASELINE[0]), qc.day_start(EVAL) + 86400)
LAT, LON = 40.5, -73.8
ANCHORED, MOVER, FAR_AWAY = "367000001", "367000009", "366000001"


def traffic():
    out = []
    d0 = qc.day_start(EVAL)
    for t in range(d0 + 8 * 3600, d0 + 16 * 3600, 60):  # anchored vessel, every minute
        out.append(Receipt(ANCHORED, t, LAT, LON))
    for t in range(d0 + 8 * 3600, d0 + 12 * 3600, 60):  # steaming east at ~12 km/h
        out.append(Receipt(MOVER, t, 40.3, -74.25 + (t - d0 - 8 * 3600) / 3600 * 12 / 85))
    for day in [EVAL, *BASELINE]:
        base = qc.day_start(day)
        for n in range(8):  # peers within ~2 km, every minute from 06:00 to 18:00
            for t in range(base + 6 * 3600 + n, base + 18 * 3600, 60):
                out.append(Receipt(f"36{n + 1:07d}", t, LAT + 0.01 * (n % 3), LON - 0.01 * (n % 4)))
        out.append(Receipt(FAR_AWAY, base + 9 * 3600, 30.0, -80.0))
    return out


def run(**kw):
    args = dict(eval_day=EVAL, window_start=WINDOW[0], window_end=WINDOW[1], available_days=DAYS,
                near=3, far=1, gap_minutes=90, seed=7)
    args.update(kw)
    return qc.run_controls(traffic(), CFG, REGION, **args)


class TestFocalPath(unittest.TestCase):
    def test_focal_events_equal_the_detectors_events_for_that_vessel(self):
        receipts = traffic()
        d0 = qc.day_start(EVAL)
        receipts = [r for r in receipts if not (r.mmsi == ANCHORED and d0 + 10 * 3600 < r.t < d0 + 11 * 3600 + 1800)]
        everything = cg.detect(receipts, CFG, window_start=WINDOW[0], window_end=WINDOW[1], available_days=DAYS)
        for mmsi in (ANCHORED, MOVER):
            mine = qc.focal_events(receipts, mmsi, CFG, window_start=WINDOW[0], window_end=WINDOW[1],
                                   available_days=DAYS)
            self.assertEqual(mine, [e for e in everything if e["participants"] == [mmsi]])
        self.assertTrue(any(e["status"] == "final" for e in everything if e["participants"] == [ANCHORED]))

    def test_neighbourhood_is_exactly_the_receipts_within_the_radius(self):
        receipts = traffic()
        centres = ((LAT, LON), (40.3, -74.1))  # ~25 km apart: each finds receipts the other misses
        radius = CFG["coverage_radius_km"] * 1000
        got = qc.Neighbourhood(receipts).near(centres, radius, exclude=ANCHORED)
        want = [r for r in receipts if r.mmsi != ANCHORED and r.position is not None
                and any(cg.haversine_m(r.lat, r.lon, c[0], c[1]) <= radius for c in centres)]
        self.assertEqual(Counter(map(id, got)), Counter(map(id, want)))
        self.assertTrue({MOVER, "360000001"} <= {r.mmsi for r in got})


class TestSelection(unittest.TestCase):
    def test_cases_follow_the_rules_and_are_reproducible(self):
        by = {}
        for r in traffic():
            by.setdefault(r.mmsi, []).append(r)
        cases = qc.select_cases(by, REGION, EVAL, CFG, near=3, far=1, gap_minutes=90, seed=7)
        self.assertEqual(cases, qc.select_cases(by, REGION, EVAL, CFG, near=3, far=1, gap_minutes=90, seed=7))
        self.assertEqual(Counter(c.kind for c in cases), {"near": 3, "far": 1})
        self.assertEqual(len({c.mmsi for c in cases}), len(cases))
        self.assertEqual([c.mmsi for c in cases if c.kind == "far"], [MOVER])
        self.assertNotIn(FAR_AWAY, {c.mmsi for c in cases})
        for c in cases:
            self.assertGreater(c.t_next - c.t_prev, 90 * 60)
            self.assertLessEqual(c.t_next - c.t_prev, 100 * 60)
            self.assertGreaterEqual(c.removed, 5)
            self.assertEqual(c.kind == "far", c.separation_km > CFG["coverage_max_endpoint_separation_km"])

    def test_gap_length_must_be_reviewable(self):
        with self.assertRaises(ValueError):
            qc.select_cases({}, REGION, EVAL, CFG, near=1, far=0, gap_minutes=30, seed=1)


class TestControls(unittest.TestCase):
    def test_every_control_meets_its_expectation_on_synthetic_traffic(self):
        cases, rows = run()
        summary = qc.summarize(rows)
        for control in qc.CONTROLS:
            with self.subTest(control=control):
                self.assertTrue(summary[control]["all_passed"], summary[control])
                self.assertEqual(summary[control]["recovered_exact"], summary[control]["cases"])
        self.assertEqual(summary["focal_only"]["by_coverage"], {"supported": 3})
        self.assertEqual(summary["local_outage"]["by_coverage"], {"coverage_drop": 3})
        self.assertEqual(summary["missing_day"]["by_reason"], {"ingestion_hole": 3})
        self.assertEqual(summary["no_baseline"]["by_reason"], {"zero_baseline": 3})
        self.assertIn("endpoints_far_apart", summary["far_endpoints"]["by_reason"])
        self.assertEqual(summary["contrast"]["of_those_coverage_drop_under_local_outage"], 3)
        self.assertTrue(all(r["subset_exact"] for r in rows if "subset_exact" in r))

    def test_a_detector_that_always_says_supported_fails_the_controls(self):
        real = cg.decide_coverage
        always = lambda *a, **k: ("supported", dict(real(*a, **k)[1], reasons=[]))
        with mock.patch.object(cg, "decide_coverage", always):
            _, rows = run()
        summary = qc.summarize(rows)
        for control in ("local_outage", "missing_day", "no_baseline", "far_endpoints"):
            self.assertFalse(summary[control]["all_passed"], control)

    def test_a_gap_that_is_not_recovered_exactly_fails(self):
        case = qc.Case(ANCHORED, 100, 200, 5, 0.0, "near")
        self.assertFalse(qc.passes("focal_only", qc.outcome([], case)))
        moved = {"status": "final", "participants": [ANCHORED], "window_start": cg._iso(100),
                 "window_end": cg._iso(260), "coverage_status": "supported", "evidence": {"reasons": []}}
        self.assertFalse(qc.passes("focal_only", qc.outcome([moved], case)))

    def test_unknown_for_the_wrong_reason_fails(self):
        wrong = lambda reasons: {"recovered_exact": True, "coverage_status": "unknown", "reasons": reasons}
        self.assertFalse(qc.passes("far_endpoints", wrong(["zero_baseline"])))
        self.assertFalse(qc.passes("missing_day", wrong(["insufficient_baseline"])))
        self.assertFalse(qc.passes("no_baseline", wrong(["ingestion_hole"])))
        self.assertTrue(qc.passes("far_endpoints", wrong(["endpoints_far_apart", "zero_baseline"])))
        self.assertFalse(qc.passes("missing_day", {"recovered_exact": True, "coverage_status": "supported",
                                                   "reasons": ["ingestion_hole"]}))

    def test_summary_carries_no_vessel_identifiers(self):
        cases, rows = run()
        text = json.dumps(qc.summarize(rows))
        for case in cases:
            self.assertNotIn(case.mmsi, text)
        self.assertNotIn(FAR_AWAY, text)


if __name__ == "__main__":
    unittest.main()
