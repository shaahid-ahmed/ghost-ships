"""Tests for the GS-13 measured capacity projection (pure; no Spark/PyArrow).

Pins the measured-anchored math and the key capacity finding: at peak sizing
with full retention the 366-day lake exceeds current cluster free space, and
only reduced-retention scenarios fit. These are a projection, never an approval.
"""
import importlib.util
from pathlib import Path
import unittest

from ghost_ships.lake.shard_plan import REQUIRED_COMPONENTS

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "gs13_capacity_projection.py"
_spec = importlib.util.spec_from_file_location("gs13_capacity_projection", _SCRIPT)
assert _spec is not None and _spec.loader is not None
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)


class CapacityProjectionTests(unittest.TestCase):
    def test_per_row_bytes_are_positive_and_ordered(self):
        pr = mod.per_row_bytes()
        self.assertEqual(set(pr), {"raw", "typed_bronze", "silver"})
        # silver (two 15-col branches) > typed bronze > raw csv.zst, per byte/row.
        self.assertGreater(pr["silver"], pr["typed_bronze"])
        self.assertGreater(pr["typed_bronze"], pr["raw"])

    def test_day_components_carry_all_eight_and_gold_checkpoints_zero(self):
        c = mod.day_components(mod.ANCHOR_ROWS)
        self.assertEqual(set(c), set(REQUIRED_COMPONENTS))
        self.assertEqual(c["gold"], 0)          # not built
        self.assertEqual(c["checkpoints"], 0)   # local scratch, outside HDFS quota
        self.assertEqual(c["quarantine"], 0)    # measured zero structural rows

    def test_anchor_day_reproduces_measured_bytes(self):
        c = mod.day_components(mod.ANCHOR_ROWS)
        self.assertEqual(c["raw"], mod.MEASURED["raw"])
        self.assertEqual(c["silver"], mod.MEASURED["silver"])
        self.assertEqual(c["old_new_snapshots"], mod.MEASURED["silver"])  # one extra generation

    def test_retention_levers_reduce_size(self):
        full = sum(mod.day_components(mod.ANCHOR_ROWS).values())
        no_typed = sum(mod.day_components(mod.ANCHOR_ROWS, keep_typed_bronze=False).values())
        no_old_new = sum(mod.day_components(mod.ANCHOR_ROWS, keep_old_new=False).values())
        self.assertLess(no_typed, full)
        self.assertLess(no_old_new, full)

    def test_replication_overhead_scales_base(self):
        base = sum(mod.day_components(1000, replication=1).values())
        r3 = mod.day_components(1000, replication=3)
        self.assertEqual(r3["replication_overhead"], 2 * base)

    def test_year_has_366_days_and_peak_exceeds_mean(self):
        peak = mod.build_year("peak")
        mean = mod.build_year("mean")
        self.assertEqual(len(peak), 366)
        self.assertGreater(mod.year_total_bytes(peak), mod.year_total_bytes(mean))

    def test_full_retention_peak_exceeds_cluster_free_but_reduced_fits(self):
        full = mod.evaluate_scenario("full", "peak", 1, True, True)
        reduced = mod.evaluate_scenario("no_old_new", "peak", 1, True, False)
        self.assertFalse(full["fits_cluster_free_raw"])
        self.assertFalse(full["planner"]["accepted"])
        self.assertTrue(reduced["fits_cluster_free_raw"])
        self.assertTrue(reduced["planner"]["accepted"])
        self.assertEqual(reduced["planner"]["status"], "capacity_fit_only_not_approval")
        self.assertEqual(reduced["planner"]["days_assigned"], 366)

    def test_replication_three_is_grossly_infeasible(self):
        r3 = mod.evaluate_scenario("r3", "peak", 3, True, True)
        self.assertFalse(r3["fits_cluster_free_raw"])
        self.assertFalse(r3["planner"]["accepted"])


if __name__ == "__main__":
    unittest.main()
