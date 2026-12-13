"""GS-06 injected-omission controls: selection, exact subsets, reference predictions and the
acceptance verdict. No Spark.

Synthetic NY Bight traffic: a densely reporting vessel at anchor, eight peers around it on the
evaluation day and on four same-weekday baseline days, and one vessel steaming across the core
box. The controls must recover every injected gap exactly, call the anchored vessel's silence
supported, and never call it supported when its neighbourhood went quiet too, when the day is
not an available source, or when there is no baseline; the steaming vessel's gap is unknown.
Acceptance needs the full requested selection and a positive supported -> coverage_drop
contrast, so a detector that always answers unknown fails and a short selection is incomplete.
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
P = cg._params(CFG)
WINDOW = (qc.day_start(BASELINE[0]), qc.day_start(EVAL) + 86400)
LAT, LON = 40.5, -73.8
ANCHORED, MOVER, FAR_AWAY = "367000001", "367000009", "366000001"
PEERS = [f"36{n + 1:07d}" for n in range(8)]


def traffic(peers_on=(EVAL, *BASELINE), n_peers=8):
    out = []
    d0 = qc.day_start(EVAL)
    for t in range(d0 + 8 * 3600, d0 + 16 * 3600, 60):  # anchored vessel, every minute
        out.append(Receipt(ANCHORED, t, LAT, LON))
    for t in range(d0 + 8 * 3600, d0 + 12 * 3600, 60):  # steaming east at ~12 km/h
        out.append(Receipt(MOVER, t, 40.3, -74.25 + (t - d0 - 8 * 3600) / 3600 * 12 / 85))
    for day in [EVAL, *BASELINE]:
        base = qc.day_start(day)
        if day in peers_on:
            for n in range(n_peers):  # peers within ~2 km, every minute from 06:00 to 18:00
                for t in range(base + 6 * 3600 + n, base + 18 * 3600, 60):
                    out.append(Receipt(PEERS[n], t, LAT + 0.01 * (n % 3), LON - 0.01 * (n % 4)))
        out.append(Receipt(FAR_AWAY, base + 9 * 3600, 30.0, -80.0))
    return out


def run(receipts=None, **kw):
    args = dict(eval_day=EVAL, window_start=WINDOW[0], window_end=WINDOW[1], available_days=DAYS,
                near=3, far=1, gap_minutes=90, seed=7)
    args.update(kw)
    return qc.run_controls(traffic() if receipts is None else receipts, CFG, REGION, **args)


def by_vessel(receipts):
    by = {}
    for r in receipts:
        by.setdefault(r.mmsi, []).append(r)
    return by


def judge(cases, rows, selection):
    summary = qc.summarize(rows)
    exact = [r["subset_exact"] for r in rows if "subset_exact" in r]
    return summary, qc.verdict(selection, summary, exact)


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
        by = by_vessel(traffic())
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

    def test_selection_counts_add_up_and_record_a_shortfall(self):
        stats = {}
        cases = qc.select_cases(by_vessel(traffic()), REGION, EVAL, CFG, near=20, far=1, gap_minutes=90,
                                seed=7, stats=stats)
        # anchored vessel + 8 peers can give near windows; only the steaming vessel gives far ones
        self.assertEqual(stats["eligible_vessels"], {"near": 9, "far": 1})
        self.assertEqual(stats["selected"], {"near": 9, "far": 1})
        self.assertEqual(stats["shortfall"], {"near": 11, "far": 0})
        self.assertFalse(stats["complete"])
        for kind in ("near", "far"):
            self.assertEqual(stats["eligible_vessels"][kind],
                             stats["selected"][kind] + sum(stats["excluded"][kind].values()))
        self.assertEqual(len(cases), 10)
        full = {}
        qc.select_cases(by_vessel(traffic()), REGION, EVAL, CFG, near=3, far=1, gap_minutes=90, seed=7, stats=full)
        self.assertTrue(full["complete"])
        self.assertEqual(full["excluded"]["near"]["over_target"], 6)


class TestReference(unittest.TestCase):
    def test_reference_agrees_with_the_detector_on_every_control_input(self):
        cases, rows, _ = run(near=9, far=1)
        checked = [r for r in rows if r["control"] in qc.REFERENCE_CONTROLS]
        self.assertEqual(len(checked), 18)
        for r in checked:
            self.assertEqual((r["coverage_status"], set(r["reasons"])),
                             (r["expected_status"], set(r["expected_reasons"])), r)

    def test_reference_predicts_sparse_peers_and_insufficient_baseline(self):
        receipts = traffic(n_peers=3)  # 2-3 peers per endpoint: below the 5-peer minimum
        case = qc.select_cases(by_vessel(receipts), REGION, EVAL, CFG, near=1, far=0,
                               gap_minutes=90, seed=1)[0]
        prev, nxt = qc.injected_points([r for r in receipts if r.mmsi == case.mmsi], case)
        kept = [r for r in receipts if not (r.mmsi == case.mmsi and case.t_prev < r.t < case.t_next)]
        got = qc.reference_coverage(case, prev[1], nxt[1], kept, P, window_start=WINDOW[0],
                                    window_end=WINDOW[1], available_days=DAYS)
        self.assertEqual(got, ("unknown", ["sparse_peers"]))
        self.assertEqual(cg._classify(case.mmsi, prev, nxt, P, self.index(kept), *WINDOW, DAYS)[0], "unknown")
        short = qc.reference_coverage(case, prev[1], nxt[1], kept, P, window_start=qc.day_start("2024-01-20"),
                                      window_end=WINDOW[1], available_days=DAYS)
        self.assertEqual(short, ("unknown", ["insufficient_baseline"]))

    @staticmethod
    def index(receipts):
        idx = cg._PeerIndex(int(P["coverage_bin_minutes"] * 60))
        idx.add(receipts)
        return idx


class TestControls(unittest.TestCase):
    def test_every_control_meets_its_expectation_on_synthetic_traffic(self):
        cases, rows, selection = run()
        summary, decision = judge(cases, rows, selection)
        for control in qc.CONTROLS:
            with self.subTest(control=control):
                self.assertTrue(summary[control]["all_passed"], summary[control])
                self.assertEqual(summary[control]["recovered_exact"], summary[control]["cases"])
        self.assertEqual(summary["focal_only"]["by_coverage"], {"supported": 3})
        self.assertEqual(summary["local_outage"]["by_coverage"], {"coverage_drop": 3})
        self.assertEqual(summary["missing_day"]["by_reason"], {"ingestion_hole": 3})
        self.assertEqual(summary["no_baseline"]["by_reason"], {"zero_baseline": 3})
        self.assertIn("endpoints_far_apart", summary["far_endpoints"]["by_reason"])
        self.assertEqual(summary["contrast"]["adequately_covered"], 3)
        self.assertEqual(summary["contrast"]["supported_then_coverage_drop"], 3)
        self.assertTrue(summary["contrast"]["holds"])
        self.assertTrue(all(r["subset_exact"] for r in rows if "subset_exact" in r))
        self.assertEqual(decision, {"status": "passed", "ok": True, "problems": []})

    def test_a_detector_that_always_says_unknown_fails(self):
        real = cg.decide_coverage
        unknown = lambda *a, **k: ("unknown", dict(real(*a, **k)[1], reasons=["sparse_peers"]))
        with mock.patch.object(cg, "decide_coverage", unknown):
            cases, rows, selection = run()
        summary, decision = judge(cases, rows, selection)
        self.assertEqual(decision["status"], "failed")
        self.assertFalse(decision["ok"])
        self.assertFalse(summary["focal_only"]["all_passed"])
        self.assertFalse(summary["local_outage"]["all_passed"])
        self.assertFalse(summary["contrast"]["holds"])
        self.assertEqual(summary["contrast"]["supported_then_coverage_drop"], 0)
        self.assertTrue(any(p.startswith("contrast:") for p in decision["problems"]))

    def test_a_detector_that_always_says_supported_fails(self):
        real = cg.decide_coverage
        always = lambda *a, **k: ("supported", dict(real(*a, **k)[1], reasons=[]))
        with mock.patch.object(cg, "decide_coverage", always):
            cases, rows, selection = run()
        summary, decision = judge(cases, rows, selection)
        for control in ("local_outage", "missing_day", "no_baseline", "far_endpoints"):
            self.assertFalse(summary[control]["all_passed"], control)
        self.assertEqual(decision["status"], "failed")

    def test_no_adequately_covered_case_means_no_pass(self):
        # no peers anywhere: every control behaves as specified, but there is nothing to contrast
        cases, rows, selection = run(traffic(peers_on=()), near=1, far=1)
        summary, decision = judge(cases, rows, selection)
        for control in qc.CONTROLS:
            self.assertTrue(summary[control]["all_passed"], control)
        self.assertEqual(summary["contrast"]["adequately_covered"], 0)
        self.assertEqual(summary["contrast"]["not_adequately_covered"]["expected_by_reason"], {"zero_baseline": 1})
        self.assertEqual(decision["status"], "failed")
        self.assertIn("contrast: no adequately covered case was selected", decision["problems"])

    def test_a_short_selection_is_incomplete_not_passed(self):
        cases, rows, selection = run(near=20, far=1)
        summary, decision = judge(cases, rows, selection)
        for control in qc.CONTROLS:
            self.assertTrue(summary[control]["all_passed"], control)  # everything that ran was fine
        self.assertTrue(summary["contrast"]["holds"])
        self.assertEqual(decision["status"], "incomplete")
        self.assertFalse(decision["ok"])
        self.assertEqual(decision["problems"], ["selected 9 of 20 near cases"])

    def test_a_gap_that_is_not_recovered_exactly_fails(self):
        case = qc.Case(ANCHORED, 100, 200, 5, 0.0, "near")
        self.assertFalse(qc.passes("focal_only", qc.outcome([], case), ("supported", [])))
        moved = {"status": "final", "participants": [ANCHORED], "window_start": cg._iso(100),
                 "window_end": cg._iso(260), "coverage_status": "supported", "evidence": {"reasons": []}}
        self.assertFalse(qc.passes("focal_only", qc.outcome([moved], case), ("supported", [])))

    def test_reference_controls_must_match_the_prediction(self):
        res = lambda status, reasons: {"recovered_exact": True, "coverage_status": status, "reasons": reasons}
        self.assertTrue(qc.passes("focal_only", res("supported", []), ("supported", [])))
        self.assertFalse(qc.passes("focal_only", res("unknown", ["sparse_peers"]), ("supported", [])))
        self.assertTrue(qc.passes("focal_only", res("unknown", ["sparse_peers"]), ("unknown", ["sparse_peers"])))
        self.assertFalse(qc.passes("focal_only", res("unknown", ["zero_baseline"]), ("unknown", ["sparse_peers"])))
        self.assertFalse(qc.passes("local_outage", res("supported", []), ("supported", [])))
        self.assertTrue(qc.passes("local_outage", res("coverage_drop", []), ("coverage_drop", [])))
        with self.assertRaises(ValueError):
            qc.passes("focal_only", res("supported", []))

    def test_unknown_for_the_wrong_reason_fails(self):
        wrong = lambda reasons: {"recovered_exact": True, "coverage_status": "unknown", "reasons": reasons}
        self.assertFalse(qc.passes("far_endpoints", wrong(["zero_baseline"])))
        self.assertFalse(qc.passes("missing_day", wrong(["insufficient_baseline"])))
        self.assertFalse(qc.passes("no_baseline", wrong(["ingestion_hole"])))
        self.assertTrue(qc.passes("far_endpoints", wrong(["endpoints_far_apart", "zero_baseline"])))
        self.assertFalse(qc.passes("missing_day", {"recovered_exact": True, "coverage_status": "supported",
                                                   "reasons": ["ingestion_hole"]}))

    def test_summary_carries_no_vessel_identifiers(self):
        cases, rows, selection = run()
        text = json.dumps([qc.summarize(rows), selection])
        for case in cases:
            self.assertNotIn(case.mmsi, text)
        self.assertNotIn(FAR_AWAY, text)


if __name__ == "__main__":
    unittest.main()
