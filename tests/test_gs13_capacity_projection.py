"""Tests for the GS-13 measured capacity projection (pure; no Spark/PyArrow).

Pins the measured-anchored math and the corrected key finding: for a fresh first publish or future per-day cleanup policy the 366-day
lake fits at R1. With current no-cleanup code a retained old generation
for every day exceeds capacity, as does replication 3. These are a projection, never an approval.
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

    def test_publish_model_controls_old_new_coexistence(self):
        # Fresh first publish or proposed cleanup: zero old generations; #55 does
        # NOT delete old generations after the swap.
        # so steady-state old_new = 0. Year-wide republish doubles silver per day.
        per_day = mod.day_components(mod.ANCHOR_ROWS, coexistence="per_day")
        year_wide = mod.day_components(mod.ANCHOR_ROWS, coexistence="year_wide")
        self.assertEqual(per_day["old_new_snapshots"], 0)
        self.assertEqual(year_wide["old_new_snapshots"], mod.MEASURED["silver"])
        self.assertLess(sum(per_day.values()), sum(year_wide.values()))

    def test_dropping_typed_bronze_reduces_size(self):
        full = sum(mod.day_components(mod.ANCHOR_ROWS).values())
        no_typed = sum(mod.day_components(mod.ANCHOR_ROWS, keep_typed_bronze=False).values())
        self.assertLess(no_typed, full)

    def test_replication_overhead_scales_base(self):
        base = sum(mod.day_components(1000, replication=1).values())
        r3 = mod.day_components(1000, replication=3)
        self.assertEqual(r3["replication_overhead"], 2 * base)

    def test_year_has_366_days_and_peak_exceeds_mean(self):
        peak = mod.build_year("peak")
        mean = mod.build_year("mean")
        self.assertEqual(len(peak), 366)
        self.assertGreater(mod.year_total_bytes(peak), mod.year_total_bytes(mean))

    def test_full_retention_fits_under_per_day_publish_but_not_year_wide(self):
        per_day = mod.evaluate_scenario("per_day", "peak", 1, True, "per_day")
        year_wide = mod.evaluate_scenario("year_wide", "peak", 1, True, "year_wide")
        # Fresh first publish fits; retaining one old generation per day does not.
        self.assertTrue(per_day["fits_cluster_free_raw"])
        self.assertTrue(per_day["planner"]["accepted"])
        self.assertEqual(per_day["planner"]["status"], "capacity_fit_only_not_approval")
        self.assertEqual(per_day["planner"]["days_assigned"], 366)
        self.assertFalse(year_wide["fits_cluster_free_raw"])
        self.assertFalse(year_wide["planner"]["accepted"])

    def test_transient_is_additional_to_the_100_gib_reserve(self):
        result = mod.evaluate_scenario("per_day", "peak", 1, True, "per_day")
        transient = round(mod.per_row_bytes()["silver"] * max(mod.SEASONAL_ROWS.values()))
        self.assertGreater(transient, 0)
        self.assertAlmostEqual(result["one_day_republish_transient_gib"],
                               transient / mod.GIB, places=2)
        self.assertEqual(result["fits_with_100gib_reserve"],
                         result["year_total_bytes"] + transient + 100 * mod.GIB
                         <= mod.CLUSTER_FREE_BYTES)
        self.assertTrue(result["fits_with_100gib_reserve"])

    def test_unknown_retention_model_rejected(self):
        with self.assertRaisesRegex(ValueError, "coexistence"):
            mod.day_components(1000, coexistence="none")

    def test_replication_three_is_infeasible(self):
        r3 = mod.evaluate_scenario("r3", "peak", 3, True, "per_day")
        self.assertFalse(r3["fits_cluster_free_raw"])
        self.assertFalse(r3["planner"]["accepted"])

    def test_two_owners_measured_ak12486_has_real_usage(self):
        os = mod.owners(measured_only=False)
        by = {o.owner: o for o in os}
        self.assertIn("ak12486_nyu_edu", by)
        self.assertEqual(by["ak12486_nyu_edu"].used_bytes, mod.AK12486_USED_BYTES)
        self.assertGreater(by["ak12486_nyu_edu"].used_bytes, 0)  # not a used=0 placeholder

    def test_vsr6010_measured_gate1_quota_shard4_consent(self):
        os = mod.owners(measured_only=False)
        by = {o.owner: o for o in os}
        self.assertIn("vsr6010_nyu_edu", by)
        self.assertEqual(by["vsr6010_nyu_edu"].used_bytes, mod.VSR6010_USED_BYTES)
        self.assertGreater(by["vsr6010_nyu_edu"].used_bytes, 0)  # not a used=0 placeholder
        self.assertEqual(by["vsr6010_nyu_edu"].quota_bytes, mod.HOME_QUOTA_BYTES)
        self.assertEqual(by["vsr6010_nyu_edu"].free_bytes,
                         mod.HOME_QUOTA_BYTES - mod.VSR6010_USED_BYTES)


if __name__ == "__main__":
    unittest.main()
