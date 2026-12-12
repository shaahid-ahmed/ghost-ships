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


def cap(owner, quota, free, reserved, measured_at="2026-12-12"):
    """OwnerCapacity with a valid measurement stamp unless a test overrides it."""
    return OwnerCapacity(owner, quota, free, reserved, measured_at)


def exact(day, size):
    """A day whose total physical peak is exactly ``size`` bytes."""
    return DayPeak(day, dict(raw=size, typed_bronze=0, silver=0, replication_overhead=0,
                             old_new_snapshots=0, quarantine=0, gold=0, checkpoints=0))


def year():
    start = date(2024, 1, 1)
    return [peak((start + timedelta(days=n)).isoformat()) for n in range(366)]


class ShardPlanTests(unittest.TestCase):
    def test_synthetic_full_year_assigns_every_day_with_quota_and_shared_headroom(self):
        days = year()
        owners = [cap(f"owner-{n}", 500, 500, 25) for n in range(5)]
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
            plan_owner_shards(year()[:-1], [cap("a", 5000, 5000, 1)],
                              shared_free_bytes=5000, shared_headroom_bytes=1)

    def test_bounded_pilot_is_marked_partial_not_annual_approval(self):
        days = [peak("2024-01-02"), peak("2024-01-01")]
        plan = plan_owner_shards(days, [cap("a", 20, 20, 2)],
                                 shared_free_bytes=20, shared_headroom_bytes=2,
                                 pilot_day_limit=2)
        self.assertEqual(list(plan.assignments), ["2024-01-01", "2024-01-02"])
        self.assertFalse(plan.year_complete)
        self.assertEqual(plan.status, "pilot_capacity_fit_only_not_approval")
        with self.assertRaisesRegex(ValueError, "pilot.*limit"):
            plan_owner_shards(days, [cap("a", 20, 20, 2)],
                              shared_free_bytes=20, shared_headroom_bytes=2,
                              pilot_day_limit=1)

    def test_duplicate_day_is_rejected_even_if_sizes_match(self):
        with self.assertRaisesRegex(ValueError, "duplicate"):
            plan_owner_shards([peak("2024-01-01"), peak("2024-01-01")],
                              [cap("a", 20, 20, 1)],
                              shared_free_bytes=20, shared_headroom_bytes=1,
                              pilot_day_limit=2)

    def test_non_2024_and_noncanonical_dates_are_rejected(self):
        for bad in ("2023-12-31", "2024-02-30", "2024-1-1", "2025-01-01"):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "2024 date"):
                plan_owner_shards([peak(bad)], [cap("a", 20, 20, 1)],
                                  shared_free_bytes=20, shared_headroom_bytes=1,
                                  pilot_day_limit=1)

    def test_skew_aware_largest_first_is_order_independent(self):
        days = [peak("2024-01-01", raw=5), peak("2024-01-02", raw=4),
                peak("2024-01-03", raw=3), peak("2024-01-04", raw=2)]
        owners = [cap(name, 15, 15, 0) for name in ("a", "b")]
        first = plan_owner_shards(days, owners, shared_free_bytes=30,
                                  shared_headroom_bytes=0, pilot_day_limit=4)
        second = plan_owner_shards(reversed(days), reversed(owners), shared_free_bytes=30,
                                   shared_headroom_bytes=0, pilot_day_limit=4)
        self.assertEqual(first, second)
        self.assertEqual(first.owner_totals, {"a": 15, "b": 15})
        self.assertEqual(first.assignments,
                         {"2024-01-01": "a", "2024-01-02": "b",
                          "2024-01-03": "b", "2024-01-04": "a"})

    def test_quota_not_free_space_is_the_binding_owner_limit(self):
        # Quota (10) is far below free space (1000): the plan must be bounded by
        # quota, which is the PO's real case (500 GiB quota, ~1.3 TiB free).
        days = [peak("2024-01-01", raw=6), peak("2024-01-02", raw=6)]  # sizes 10, 10
        owner = cap("a", 10, 1000, 0)  # one day (10) fits by quota, two do not
        plan = plan_owner_shards([days[0]], [owner], shared_free_bytes=1000,
                                 shared_headroom_bytes=0, pilot_day_limit=1)
        self.assertEqual(plan.owner_totals, {"a": 10})
        with self.assertRaisesRegex(ValueError, "no owner fit|largest-first"):
            plan_owner_shards(days, [owner], shared_free_bytes=1000,
                              shared_headroom_bytes=0, pilot_day_limit=2)
        # Lifting only the quota (free space already ample) lets both days fit,
        # proving quota, not free space, was the binding constraint above.
        ok = plan_owner_shards(days, [cap("a", 1000, 1000, 0)], shared_free_bytes=1000,
                               shared_headroom_bytes=0, pilot_day_limit=2)
        self.assertEqual(ok.owner_totals, {"a": 20})

    def test_missing_or_negative_physical_layer_fails_closed(self):
        for components in ({"raw": 1},
                           dict(raw=1, typed_bronze=1, silver=1, replication_overhead=1,
                                old_new_snapshots=-1, quarantine=0, gold=0, checkpoints=0)):
            with self.subTest(components=components), self.assertRaisesRegex(ValueError, "component"):
                plan_owner_shards([DayPeak("2024-01-01", components)],
                                  [cap("a", 20, 20, 0)],
                                  shared_free_bytes=20, shared_headroom_bytes=0,
                                  pilot_day_limit=1)

    def test_unknown_or_private_owner_quota_cannot_be_assumed(self):
        for owner in (cap("private", None, 20, 0),
                      cap("unknown", 20, None, 0)):
            with self.subTest(owner=owner), self.assertRaisesRegex(ValueError, "owner.*quota|owner.*free"):
                plan_owner_shards([peak("2024-01-01")], [cap("known", 20, 20, 0), owner],
                                  shared_free_bytes=50, shared_headroom_bytes=0,
                                  pilot_day_limit=1)

    def test_unmeasured_owner_capacity_cannot_be_assumed(self):
        for bad in (None, "", "   ", "guess", "2026/12/12",
                    "2026-12-12garbage", "2026-12-12Tnotatime"):
            with self.subTest(measured_at=bad), self.assertRaisesRegex(ValueError, "measured_at"):
                plan_owner_shards([peak("2024-01-01")],
                                  [OwnerCapacity("a", 20, 20, 0, bad)],
                                  shared_free_bytes=20, shared_headroom_bytes=0,
                                  pilot_day_limit=1)

    def test_existing_home_usage_reduces_available_quota(self):
        # A 20-byte quota home already holding 15 bytes can accept only 5 more,
        # even though free space is ample; a 10-byte day must not be planned.
        day = exact("2024-01-01", 10)
        tight = OwnerCapacity("a", 20, 1000, 0, "2026-12-12", used_bytes=15)
        with self.assertRaisesRegex(ValueError, "no owner fit|largest-first"):
            plan_owner_shards([day], [tight], shared_free_bytes=1000,
                              shared_headroom_bytes=0, pilot_day_limit=1)
        # Draining usage to 5 leaves a 15-byte ceiling, so the same day fits —
        # proving used_bytes, not free space, was the binding constraint.
        loose = OwnerCapacity("a", 20, 1000, 0, "2026-12-12", used_bytes=5)
        ok = plan_owner_shards([day], [loose], shared_free_bytes=1000,
                               shared_headroom_bytes=0, pilot_day_limit=1)
        self.assertEqual(ok.owner_totals, {"a": 10})
        with self.assertRaisesRegex(ValueError, "used_bytes.*exceeds quota"):
            plan_owner_shards([day], [OwnerCapacity("a", 20, 1000, 0, "2026-12-12", used_bytes=21)],
                              shared_free_bytes=1000, shared_headroom_bytes=0, pilot_day_limit=1)

    def test_best_fit_packing_places_the_largest_day_tightly(self):
        # Owner a holds 6, b holds 4. Days sized 4, 3, 3 (total 10 == capacity).
        # Best-fit puts the 4 in b (leftover 0) and both 3s in a; worst-fit would
        # put the 4 in a and then strand a 3. Success with this exact assignment
        # therefore distinguishes documented best-fit from worst-fit.
        days = [exact("2024-01-01", 4), exact("2024-01-02", 3), exact("2024-01-03", 3)]
        owners = [cap("a", 6, 6, 0), cap("b", 4, 4, 0)]
        plan = plan_owner_shards(days, owners, shared_free_bytes=100,
                                 shared_headroom_bytes=0, pilot_day_limit=3)
        self.assertEqual(plan.assignments,
                         {"2024-01-01": "b", "2024-01-02": "a", "2024-01-03": "a"})
        self.assertEqual(plan.owner_totals, {"a": 6, "b": 4})

    def test_measured_at_rejects_impossible_future_and_naive_timestamps(self):
        for bad in ("2026-02-30", "2099-01-01",
                    "2026-12-12T10:00:00", "2099-01-01T00:00:00+00:00"):
            with self.subTest(measured_at=bad), self.assertRaisesRegex(ValueError, "measured_at"):
                plan_owner_shards([peak("2024-01-01")],
                                  [OwnerCapacity("a", 20, 20, 0, bad)],
                                  shared_free_bytes=20, shared_headroom_bytes=0,
                                  pilot_day_limit=1)
        # A past UTC-offset timestamp is accepted.
        ok = plan_owner_shards([peak("2024-01-01")],
                               [OwnerCapacity("a", 20, 20, 0, "2024-06-01T00:00:00Z")],
                               shared_free_bytes=20, shared_headroom_bytes=0,
                               pilot_day_limit=1)
        self.assertEqual(ok.owner_totals, {"a": 5})

    def test_shared_free_and_reserved_headroom_are_hard_caps(self):
        with self.assertRaisesRegex(ValueError, "shared.*capacity"):
            plan_owner_shards([peak("2024-01-01")], [cap("a", 20, 20, 0)],
                              shared_free_bytes=6, shared_headroom_bytes=2,
                              pilot_day_limit=1)
        with self.assertRaisesRegex(ValueError, "no owner fit|largest-first"):
            plan_owner_shards([peak("2024-01-01")], [cap("a", 20, 6, 2)],
                              shared_free_bytes=20, shared_headroom_bytes=0,
                              pilot_day_limit=1)

    def test_full_year_requires_five_distinct_verified_owner_inputs(self):
        with self.assertRaisesRegex(ValueError, "five.*owner"):
            plan_owner_shards(year(), [cap("only-known-owner", 5000, 5000, 0)],
                              shared_free_bytes=5000, shared_headroom_bytes=0)

    def test_duplicate_owner_names_are_not_collapsed(self):
        with self.assertRaisesRegex(ValueError, "duplicate owner"):
            plan_owner_shards([peak("2024-01-01")],
                              [cap("a", 20, 20, 0), cap("a", 20, 20, 0)],
                              shared_free_bytes=50, shared_headroom_bytes=0,
                              pilot_day_limit=1)

    def test_unmeasured_shared_capacity_or_headroom_fails_closed(self):
        for free, reserve in ((None, 0), (-1, 0), (20, None), (20, -1), (20, 21)):
            with self.subTest(free=free, reserve=reserve), self.assertRaises(ValueError):
                plan_owner_shards([peak("2024-01-01")], [cap("a", 20, 20, 0)],
                                  shared_free_bytes=free, shared_headroom_bytes=reserve,
                                  pilot_day_limit=1)

    def test_invalid_component_types_and_unaccounted_extra_components_fail(self):
        for components in (dict(peak("2024-01-01").components, gold=None),
                           dict(peak("2024-01-01").components, raw=True),
                           dict(peak("2024-01-01").components, surprise=2)):
            with self.subTest(components=components), self.assertRaisesRegex(ValueError, "component"):
                plan_owner_shards([DayPeak("2024-01-01", components)],
                                  [cap("a", 20, 20, 0)],
                                  shared_free_bytes=20, shared_headroom_bytes=0,
                                  pilot_day_limit=1)

    def test_owner_reserved_headroom_must_be_measured_and_fit_free(self):
        for owner in (cap("a", 20, 20, None),
                      cap("a", 20, 20, -1),
                      cap("a", 20, 10, 11)):
            with self.subTest(owner=owner), self.assertRaises(ValueError):
                plan_owner_shards([peak("2024-01-01")], [owner],
                                  shared_free_bytes=20, shared_headroom_bytes=0,
                                  pilot_day_limit=1)
