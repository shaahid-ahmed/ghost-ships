"""GS-07 close-pairs benchmark integration on bounded synthetic fixes."""
from pathlib import Path
import unittest
from unittest.mock import patch

from ghost_ships.benchmark import q2 as bench
from ghost_ships.detectors import close_pairs as cp
import yaml

CFG = yaml.safe_load((Path(__file__).resolve().parents[1] / "configs/config.yaml").read_text())
START = 1704153600
SNAP = "b" * 64
FIXES = [
    cp.Fix("367000001", START + 60, 40.5, -74.0, 0.5, "r1", False, SNAP),
    cp.Fix("367000002", START + 65, 40.5005, -74.0, 0.5, "r2", False, SNAP),
    cp.Fix("367000001", START + 360, 40.5, -74.0, 0.5, "r3", False, SNAP),
    cp.Fix("367000002", START + 365, 40.5005, -74.0, 0.5, "r4", False, SNAP),
]


def run(**extra):
    args = dict(
        engine="python",
        population="synthetic",
        repetitions=3,
        source_snapshot=SNAP,
        window_start=START,
        window_end=START + 86400,
        max_rows=10,
    )
    args.update(extra)
    return bench.run(FIXES, CFG, **args)


class Q2Benchmark(unittest.TestCase):
    def test_actual_detector_keeps_all_segment_values_and_separates_oracle_timing(self):
        r = run()
        self.assertEqual(r["status"], "ok")
        self.assertEqual(r["metadata"]["population"], "synthetic")
        self.assertEqual(r["metadata"]["input_rows"], 4)
        self.assertGreater(r["timings"]["count"], 0)
        self.assertEqual(len(r["timings"]["seconds"]), 3)
        self.assertGreaterEqual(r["oracle_seconds"], 0)
        self.assertEqual(r["metadata"]["output_sha256"], run()["metadata"]["output_sha256"])
        self.assertTrue(r["metadata"]["self_consistency_parity"])
        self.assertFalse(r["metadata"]["independent_oracle"])

    def test_holdout_and_unbounded_or_insufficient_runs_are_rejected(self):
        for kw in (
            dict(population="holdout"),
            dict(max_rows=3),
            dict(repetitions=2),
            dict(engine="spark"),
        ):
            with self.subTest(kw=kw), self.assertRaises(ValueError):
                run(**kw)

    def test_changed_segment_with_same_count_fails_parity(self):
        original = bench._python
        calls = 0

        def altered(*a, **kw):
            nonlocal calls
            calls += 1
            rows = original(*a, **kw)
            if calls > 1 and rows:
                rows[0]["status"] = "altered"
            return rows

        with patch.object(bench, "_python", altered):
            r = run()
        self.assertEqual(r["status"], "failed")
        self.assertIn("parity", r["error"])
        self.assertNotIn("timings", r)
        self.assertFalse(r["metadata"]["self_consistency_parity"])

    def test_self_consistency_does_not_claim_independent_oracle(self):
        # Even if the single Python implementation is deterministic, it is not
        # cross-checked against an independent engine/oracle.
        with patch.object(bench, "_python", lambda *a, **kw: [{"status": "wrong"}]):
            r = run()
        self.assertEqual(r["status"], "ok")
        self.assertTrue(r["metadata"]["self_consistency_parity"])
        self.assertFalse(r["metadata"]["independent_oracle"])

    def test_input_digest_keeps_duplicate_fixes(self):
        a = bench.input_hash(FIXES)
        self.assertEqual(a, bench.input_hash(list(reversed(FIXES))))
        self.assertNotEqual(a, bench.input_hash(FIXES + FIXES[:1]))
