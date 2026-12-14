"""GS-06 benchmark integration on bounded synthetic receipts."""
from pathlib import Path
import unittest
from unittest.mock import patch

from ghost_ships.benchmark import q1 as bench
from ghost_ships.detectors import coverage_gaps as cg
from ghost_ships.detectors.q1_pilot import load_thresholds

CFG = load_thresholds(Path(__file__).resolve().parents[1] / "configs/config.yaml")
START = 1704153600
ROWS = [cg.Receipt("367000001", START, 40.5, -74.),
        cg.Receipt("367000001", START+7200, 40.5, -74.)]


def run(**extra):
    args = dict(engine="python", population="synthetic", repetitions=3,
                source_snapshot="a"*64, window_start=START, window_end=START+86400,
                available_days=["2024-01-02"], max_rows=10)
    args.update(extra)
    return bench.run(ROWS, CFG, **args)


class Q1Benchmark(unittest.TestCase):
    def test_actual_detector_keeps_all_output_values_and_separates_oracle_timing(self):
        r = run()
        self.assertEqual(r["status"], "ok")
        self.assertEqual(r["metadata"]["population"], "synthetic")
        self.assertEqual(r["metadata"]["input_rows"], 2)
        self.assertGreater(r["timings"]["count"], 0)
        self.assertEqual(len(r["timings"]["seconds"]), 3)
        self.assertGreaterEqual(r["oracle_seconds"], 0)
        self.assertEqual(r["metadata"]["output_sha256"], run()["metadata"]["output_sha256"])

    def test_holdout_and_unbounded_or_insufficient_runs_are_rejected(self):
        for kw in (dict(population="holdout"), dict(max_rows=1), dict(repetitions=2)):
            with self.subTest(kw=kw), self.assertRaises(ValueError):
                run(**kw)

    def test_changed_evidence_with_same_ids_fails_parity(self):
        original = bench._python
        calls = 0
        def altered(*a, **kw):
            nonlocal calls
            calls += 1
            rows = original(*a, **kw)
            if calls > 1:
                rows[0]["coverage_status"] = "supported"
            return rows
        with patch.object(bench, "_python", altered):
            r = run()
        self.assertEqual(r["status"], "failed")
        self.assertIn("parity", r["error"])
        self.assertNotIn("timings", r)
        self.assertFalse(r["metadata"]["full_event_parity"])

    def test_input_digest_keeps_duplicate_receipts(self):
        a = bench.input_hash(ROWS)
        self.assertEqual(a, bench.input_hash(list(reversed(ROWS))))
        self.assertNotEqual(a, bench.input_hash(ROWS+ROWS[:1]))
