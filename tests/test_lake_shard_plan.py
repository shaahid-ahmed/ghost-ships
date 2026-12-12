"""Synthetic-only capacity contract; no cluster measurements or annual approval."""
from datetime import date, timedelta
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from ghost_ships.lake.shard_plan import DayPeak, OwnerCapacity, plan_owner_shards


def peak(day, raw=1, **overrides):
    components = dict(raw=raw, typed_bronze=1, silver=1, replication_overhead=1,
                      old_new_snapshots=1, quarantine=0, gold=0, checkpoints=0)
    components.update(overrides)
    return DayPeak(day, components)


def year():
    start = date(2024, 1, 1)
    return [peak((start + timedelta(days=n)).isoformat()) for n in range(366)]


class ShardPlanTests(unittest.TestCase):
    def test_synthetic_full_year_assigns_every_day_with_quota_and_shared_headroom(self):
        days = year()
        owners = [OwnerCapacity(f"owner-{n}", 500, 500, 25) for n in range(5)]
        plan = plan_owner_shards(days, owners, shared_free_bytes=2000,
                                 shared_headroom_bytes=100)
        self.assertEqual(len(plan.assignments), 366)
        self.assertEqual(set(plan.assignments), {day.date for day in days})
        self.assertEqual(sum(plan.owner_totals.values()), 366 * 5)
        self.assertTrue(all(plan.owner_totals[name] <= 475 for name in plan.owner_totals))
        self.assertEqual(plan.total_bytes, 366 * 5)
        self.assertTrue(plan.year_complete)
        self.assertEqual(plan.status, "capacity_fit_only_not_approval")

    def test_incomplete_year_is_rejected_without_explicit_bounded_pilot(self):
        with self.assertRaisesRegex(ValueError, "missing.*2024|pilot"):
            plan_owner_shards(year()[:-1], [OwnerCapacity("a", 5000, 5000, 1)],
                              shared_free_bytes=5000, shared_headroom_bytes=1)

    def test_bounded_pilot_is_marked_partial_not_annual_approval(self):
        days = [peak("2024-01-02"), peak("2024-01-01")]
        plan = plan_owner_shards(days, [OwnerCapacity("a", 20, 20, 2)],
                                 shared_free_bytes=20, shared_headroom_bytes=2,
                                 pilot_day_limit=2)
        self.assertEqual(list(plan.assignments), ["2024-01-01", "2024-01-02"])
        self.assertFalse(plan.year_complete)
        self.assertEqual(plan.status, "pilot_capacity_fit_only_not_approval")
        with self.assertRaisesRegex(ValueError, "pilot.*limit"):
            plan_owner_shards(days, [OwnerCapacity("a", 20, 20, 2)],
                              shared_free_bytes=20, shared_headroom_bytes=2,
                              pilot_day_limit=1)

    def test_duplicate_day_is_rejected_even_if_sizes_match(self):
        with self.assertRaisesRegex(ValueError, "duplicate"):
            plan_owner_shards([peak("2024-01-01"), peak("2024-01-01")],
                              [OwnerCapacity("a", 20, 20, 1)],
                              shared_free_bytes=20, shared_headroom_bytes=1,
                              pilot_day_limit=2)

    def test_non_2024_and_noncanonical_dates_are_rejected(self):
        for bad in ("2023-12-31", "2024-02-30", "2024-1-1", "2025-01-01"):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "2024 date"):
                plan_owner_shards([peak(bad)], [OwnerCapacity("a", 20, 20, 1)],
                                  shared_free_bytes=20, shared_headroom_bytes=1,
                                  pilot_day_limit=1)

    def test_skew_aware_largest_first_is_order_independent(self):
        days = [peak("2024-01-01", raw=5), peak("2024-01-02", raw=4),
                peak("2024-01-03", raw=3), peak("2024-01-04", raw=2)]
        owners = [OwnerCapacity(name, 15, 15, 0) for name in ("a", "b")]
        first = plan_owner_shards(days, owners, shared_free_bytes=30,
                                  shared_headroom_bytes=0, pilot_day_limit=4)
        second = plan_owner_shards(reversed(days), reversed(owners), shared_free_bytes=30,
                                   shared_headroom_bytes=0, pilot_day_limit=4)
        self.assertEqual(first, second)
        self.assertEqual(first.owner_totals, {"a": 15, "b": 15})
        self.assertEqual(first.assignments,
                         {"2024-01-01": "a", "2024-01-02": "b",
                          "2024-01-03": "b", "2024-01-04": "a"})

    def test_missing_or_negative_physical_layer_fails_closed(self):
        for components in ({"raw": 1},
                           dict(raw=1, typed_bronze=1, silver=1, replication_overhead=1,
                                old_new_snapshots=-1, quarantine=0, gold=0, checkpoints=0)):
            with self.subTest(components=components), self.assertRaisesRegex(ValueError, "component"):
                plan_owner_shards([DayPeak("2024-01-01", components)],
                                  [OwnerCapacity("a", 20, 20, 0)],
                                  shared_free_bytes=20, shared_headroom_bytes=0,
                                  pilot_day_limit=1)

    def test_unknown_or_private_owner_quota_cannot_be_assumed(self):
        for owner in (OwnerCapacity("private", None, 20, 0),
                      OwnerCapacity("unknown", 20, None, 0)):
            with self.subTest(owner=owner), self.assertRaisesRegex(ValueError, "owner.*quota|owner.*free"):
                plan_owner_shards([peak("2024-01-01")], [OwnerCapacity("known", 20, 20, 0), owner],
                                  shared_free_bytes=50, shared_headroom_bytes=0,
                                  pilot_day_limit=1)

    def test_shared_free_and_reserved_headroom_are_hard_caps(self):
        with self.assertRaisesRegex(ValueError, "shared.*capacity"):
            plan_owner_shards([peak("2024-01-01")], [OwnerCapacity("a", 20, 20, 0)],
                              shared_free_bytes=6, shared_headroom_bytes=2,
                              pilot_day_limit=1)
        with self.assertRaisesRegex(ValueError, "owner.*capacity"):
            plan_owner_shards([peak("2024-01-01")], [OwnerCapacity("a", 20, 6, 2)],
                              shared_free_bytes=20, shared_headroom_bytes=0,
                              pilot_day_limit=1)

    def test_full_year_requires_five_distinct_verified_owner_inputs(self):
        with self.assertRaisesRegex(ValueError, "five.*owner"):
            plan_owner_shards(year(), [OwnerCapacity("only-known-owner", 5000, 5000, 0)],
                              shared_free_bytes=5000, shared_headroom_bytes=0)

    def test_duplicate_owner_names_are_not_collapsed(self):
        with self.assertRaisesRegex(ValueError, "duplicate owner"):
            plan_owner_shards([peak("2024-01-01")],
                              [OwnerCapacity("a", 20, 20, 0), OwnerCapacity("a", 20, 20, 0)],
                              shared_free_bytes=50, shared_headroom_bytes=0,
                              pilot_day_limit=1)

    def test_unmeasured_shared_capacity_or_headroom_fails_closed(self):
        for free, reserve in ((None, 0), (-1, 0), (20, None), (20, -1), (20, 21)):
            with self.subTest(free=free, reserve=reserve), self.assertRaises(ValueError):
                plan_owner_shards([peak("2024-01-01")], [OwnerCapacity("a", 20, 20, 0)],
                                  shared_free_bytes=free, shared_headroom_bytes=reserve,
                                  pilot_day_limit=1)

    def test_invalid_component_types_and_unaccounted_extra_components_fail(self):
        for components in (dict(peak("2024-01-01").components, gold=None),
                           dict(peak("2024-01-01").components, raw=True),
                           dict(peak("2024-01-01").components, surprise=2)):
            with self.subTest(components=components), self.assertRaisesRegex(ValueError, "component"):
                plan_owner_shards([DayPeak("2024-01-01", components)],
                                  [OwnerCapacity("a", 20, 20, 0)],
                                  shared_free_bytes=20, shared_headroom_bytes=0,
                                  pilot_day_limit=1)

    def test_owner_reserved_headroom_must_be_measured_and_fit_free(self):
        for owner in (OwnerCapacity("a", 20, 20, None),
                      OwnerCapacity("a", 20, 20, -1),
                      OwnerCapacity("a", 20, 10, 11)):
            with self.subTest(owner=owner), self.assertRaises(ValueError):
                plan_owner_shards([peak("2024-01-01")], [owner],
                                  shared_free_bytes=20, shared_headroom_bytes=0,
                                  pilot_day_limit=1)
