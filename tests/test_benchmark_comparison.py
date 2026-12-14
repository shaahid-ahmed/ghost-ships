"""Synthetic report fixtures; their invented timings are never research evidence."""
from copy import deepcopy
import unittest

from ghost_ships.benchmark.comparison import compare


def record(engine):
    trial = {
        "status": "ok", "repetitions": 3,
        "metadata": {"sql_hash": "a" * 64, "output_hash": "b" * 64},
        "first_execution_seconds": 4,
        "timings": {"count": 2, "warmup_seconds": 1,
                    "seconds": [1, 2, 3], "median_seconds": 2, "range_seconds": 2},
    }
    return dict(status="ok", synthetic=True, engine=engine, version="fixture",
                cores=1, memory_mb=1024, repetitions=3, input_hash="c" * 64,
                input_rows=4, startup_seconds=1, setup_seconds=1,
                workloads={name: deepcopy(trial) for name in ("coverage", "intervals", "pairs")})


class Comparison(unittest.TestCase):
    def test_valid_pair_keeps_synthetic_scope_and_all_timing_phases(self):
        result = compare(record("duckdb"), record("spark"))
        self.assertEqual(result["status"], "synthetic_comparison_only")
        self.assertEqual(result["workloads"]["pairs"]["warm_median_ratio_duckdb_over_spark"], 1)
        self.assertEqual(result["engines"]["spark"]["startup_seconds"], 1)
        self.assertEqual(result["engines"]["duckdb"]["workloads"]["pairs"]["timings"]["seconds"], [1, 2, 3])

    def test_mismatched_input_budget_or_workload_is_blocked_without_ratios(self):
        for field, value in (("input_hash", "d" * 64), ("input_rows", 5),
                             ("cores", 2), ("memory_mb", 2048), ("synthetic", False)):
            spark = record("spark")
            spark[field] = value
            result = compare(record("duckdb"), spark)
            self.assertEqual(result["status"], "blocked")
            self.assertNotIn("workloads", result)
        spark = record("spark")
        del spark["workloads"]["pairs"]
        self.assertEqual(compare(record("duckdb"), spark)["status"], "blocked")

    def test_output_identity_counts_and_query_must_match(self):
        for mutate in (
            lambda t: t["metadata"].update(output_hash="d" * 64),
            lambda t: t["metadata"].update(sql_hash="d" * 64),
            lambda t: t["timings"].update(count=3),
        ):
            spark = record("spark")
            mutate(spark["workloads"]["pairs"])
            self.assertEqual(compare(record("duckdb"), spark)["status"], "blocked")

    def test_failed_partial_or_invalid_trials_never_produce_ratios(self):
        for mutate in (
            lambda t: t.update(status="failed", error="timeout"),
            lambda t: t.update(repetitions=2),
            lambda t: t["timings"].update(seconds=[1, 2]),
            lambda t: t["timings"].update(seconds=[1, float("nan"), 3]),
            lambda t: t["timings"].update(median_seconds=100),
            lambda t: t["timings"].update(range_seconds=100),
            lambda t: t.pop("first_execution_seconds"),
        ):
            spark = record("spark")
            mutate(spark["workloads"]["pairs"])
            result = compare(record("duckdb"), spark)
            self.assertEqual(result["status"], "blocked")
            self.assertNotIn("workloads", result)
            self.assertEqual(result["engines"]["spark"], spark)

    def test_two_reports_from_same_engine_are_blocked(self):
        self.assertEqual(compare(record("duckdb"), record("duckdb"))["status"], "blocked")
