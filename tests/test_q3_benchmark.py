"""GS-08 identity-evidence benchmark integration on bounded synthetic silver rows."""
from pathlib import Path
import unittest
from unittest.mock import patch

from ghost_ships.benchmark import q3 as bench
import yaml

CFG = yaml.safe_load((Path(__file__).resolve().parents[1] / "configs/config.yaml").read_text())
SNAP = "c" * 64
DIG = "d" * 64
ROWS = [
    {
        "mmsi": "367000001",
        "event_time_utc": "2024-01-02T00:00:00Z",
        "latitude": 40.5,
        "longitude": -74.0,
        "source_row_key": "a" * 64,
        "source_snapshot": SNAP,
        "source_file": "ais-2024-01-02.csv.zst",
        "source_sha256": DIG,
        "date": "2024-01-02",
        "source_date": "2024-01-02",
        "schema_version": "1",
        "sog_knots": 5.0,
        "qc_flags": [],
        "same_time_conflict": False,
        "duplicate_multiplicity": 1,
    },
    {
        "mmsi": "367000001",
        "event_time_utc": "2024-01-02T00:01:00Z",
        "latitude": 40.501,
        "longitude": -74.0,
        "source_row_key": "b" * 64,
        "source_snapshot": SNAP,
        "source_file": "ais-2024-01-02.csv.zst",
        "source_sha256": DIG,
        "date": "2024-01-02",
        "source_date": "2024-01-02",
        "schema_version": "1",
        "sog_knots": 5.0,
        "qc_flags": [],
        "same_time_conflict": False,
        "duplicate_multiplicity": 1,
    },
]
WIN = ("2024-01-02T00:00:00Z", "2024-01-03T00:00:00Z")


def run(**extra):
    args = dict(
        engine="python",
        population="synthetic",
        repetitions=3,
        source_snapshot=SNAP,
        window=WIN,
        max_rows=10,
    )
    args.update(extra)
    return bench.run(ROWS, CFG, **args)


class Q3Benchmark(unittest.TestCase):
    def test_actual_detector_keeps_full_output_and_separates_oracle_timing(self):
        r = run()
        self.assertEqual(r["status"], "ok")
        self.assertEqual(r["metadata"]["population"], "synthetic")
        self.assertEqual(r["metadata"]["input_rows"], 2)
        self.assertEqual(r["timings"]["count"], 0)
        self.assertEqual(len(r["timings"]["seconds"]), 3)
        self.assertGreaterEqual(r["oracle_seconds"], 0)
        self.assertEqual(r["metadata"]["output_sha256"], run()["metadata"]["output_sha256"])
        self.assertTrue(r["metadata"]["self_consistency_parity"])
        self.assertFalse(r["metadata"]["independent_oracle"])

        with_dup = ROWS + [dict(ROWS[0], source_row_key="e" * 64)]
        r2 = bench.run(
            with_dup,
            CFG,
            engine="python",
            population="synthetic",
            repetitions=3,
            source_snapshot=SNAP,
            window=WIN,
            max_rows=10,
        )
        self.assertGreater(r2["timings"]["count"], 0)
        self.assertEqual(r2["timings"]["count"], 1)

    def test_holdout_and_unbounded_or_insufficient_runs_are_rejected(self):
        for kw in (
            dict(population="holdout"),
            dict(max_rows=1),
            dict(repetitions=2),
            dict(engine="spark"),
        ):
            with self.subTest(kw=kw), self.assertRaises(ValueError):
                run(**kw)

    def test_changed_output_fails_parity(self):
        original = bench._python
        calls = 0

        def altered(*a, **kw):
            nonlocal calls
            calls += 1
            out = original(*a, **kw)
            if calls > 1:
                out = dict(out, duplicates=[{"altered": True}])
            return out

        with patch.object(bench, "_python", altered):
            r = run()
        self.assertEqual(r["status"], "failed")
        self.assertIn("parity", r["error"])
        self.assertNotIn("timings", r)
        self.assertFalse(r["metadata"]["self_consistency_parity"])

    def test_input_digest_keeps_duplicate_rows(self):
        a = bench.input_hash(ROWS)
        self.assertEqual(a, bench.input_hash(list(reversed(ROWS))))
        self.assertNotEqual(a, bench.input_hash(ROWS + ROWS[:1]))

    def test_self_consistency_does_not_claim_independent_oracle(self):
        with patch.object(bench, "_python", lambda *a, **kw: {"status": "wrong"}):
            r = run()
        self.assertEqual(r["status"], "ok")
        self.assertTrue(r["metadata"]["self_consistency_parity"])
        self.assertFalse(r["metadata"]["independent_oracle"])
