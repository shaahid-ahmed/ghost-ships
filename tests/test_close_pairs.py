"""GS-07 close-pair extraction: covering parity, exact filters, stitching, boundary state.

All inputs are synthetic fixtures built in this file. Nothing here is AIS data and nothing
here measures detector accuracy; it checks that the implementation does what it claims.
"""
import itertools
import math
import os
import random
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from ghost_ships.common.geo import EARTH_M, haversine_m
from ghost_ships.detectors.close_pairs import (
    ClosePairParams, Fix, WindowCarry, candidate_pairs, exact_contacts, extract_window,
    screen_fixes, stitch_contacts,
)

CFG = {
    "encounter_max_meters": 500.0,
    "encounter_max_knots": 1.0,
    "encounter_min_hours": 2.0,
    "encounter_time_tolerance_seconds": 60,
    "encounter_max_contact_gap_minutes": 5,
    "encounter_candidate_bin_minutes": 5,
}
P = ClosePairParams.from_config(CFG)
DEG_PER_M = math.degrees(1.0 / EARTH_M)  # pure-latitude offset: haversine == R * dphi


def brute_force(fixes, p):
    """Independent O(n^2) oracle: every unordered row pair passing the exact predicate."""
    out = set()
    for a, b in itertools.combinations(fixes, 2):
        if a.mmsi == b.mmsi:
            continue
        if abs(a.t - b.t) > p.time_tolerance_s:
            continue
        if haversine_m(a.lat, a.lon, b.lat, b.lon) > p.max_meters:
            continue
        out.add(frozenset((a.row_id, b.row_id)))
    return out


def as_rowsets(contacts):
    return {frozenset((c.row_a, c.row_b)) for c in contacts}


def track(mmsi, lat, lon, t0, t1, step, prefix):
    return [Fix(mmsi=mmsi, t=t, lat=lat, lon=lon, sog=0.2, row_id=f"{prefix}{t}")
            for t in range(t0, t1 + 1, step)]


class TestParams(unittest.TestCase):
    def test_reads_config_keys(self):
        self.assertEqual(P.max_meters, 500.0)
        self.assertEqual(P.time_tolerance_s, 60)
        self.assertEqual(P.max_contact_gap_s, 300)
        self.assertEqual(P.min_span_s, 7200)
        self.assertEqual(P.bin_s, 300)

    def test_rejects_nonpositive_or_missing(self):
        for key in CFG:
            bad = dict(CFG, **{key: 0})
            with self.assertRaises(ValueError, msg=key):
                ClosePairParams.from_config(bad)
            missing = {k: v for k, v in CFG.items() if k != key}
            with self.assertRaises(ValueError, msg=key):
                ClosePairParams.from_config(missing)


class TestScreen(unittest.TestCase):
    def test_every_row_is_either_eligible_or_audited(self):
        fixes = [
            Fix(1, 0, 10.0, 10.0, 0.5, "ok"),
            Fix(1, 0, 10.0, 10.0, 1.0, "sog_at_limit"),
            Fix(1, 0, 10.0, 10.0, 1.01, "fast"),
            Fix(1, 0, 10.0, 10.0, None, "nosog"),
            Fix(1, 0, 91.0, 10.0, 0.1, "badlat"),
            Fix(1, 0, 10.0, 181.0, 0.1, "badlon"),
            Fix(1, 0, float("nan"), 10.0, 0.1, "nanlat"),
            Fix(1, float("inf"), 10.0, 10.0, 0.1, "badtime"),
            Fix(1, 0, 10.0, 10.0, float("nan"), "nansog"),
            Fix(1, 0, 10.0, 10.0, -0.5, "negsog"),
        ]
        eligible, audit = screen_fixes(fixes, P)
        self.assertEqual(len(eligible) + len(audit), len(fixes))
        self.assertEqual({f.row_id for f in eligible}, {"ok", "sog_at_limit"})
        reasons = dict(audit)
        self.assertEqual(reasons["fast"], "sog_above_max")
        self.assertEqual(reasons["nosog"], "sog_unknown")
        self.assertEqual(reasons["nansog"], "sog_unknown")
        self.assertEqual(reasons["negsog"], "sog_invalid")
        for rid in ("badlat", "badlon", "nanlat"):
            self.assertEqual(reasons[rid], "position_invalid")
        self.assertEqual(reasons["badtime"], "time_invalid")


class TestCoveringParity(unittest.TestCase):
    """Bucketed candidates must equal brute force exactly: nothing missed, nothing invented."""

    def check(self, fixes, p=P):
        got = as_rowsets(exact_contacts(fixes, p)[0])
        want = brute_force(fixes, p)
        self.assertEqual(got - want, set(), "contacts the oracle rejects")
        self.assertEqual(want - got, set(), "covering missed true contacts")
        return want

    def cluster(self, rng, n, lat0, lon0, spread_deg, t_span, wrap=True):
        out = []
        for i in range(n):
            lat = max(-90.0, min(90.0, lat0 + rng.uniform(-spread_deg, spread_deg)))
            lon = lon0 + rng.uniform(-spread_deg, spread_deg) * (8 if abs(lat0) > 75 else 1)
            if wrap:
                lon = ((lon + 180.0) % 360.0) - 180.0
            out.append(Fix(rng.randint(1, max(2, n // 3)), rng.uniform(0, t_span),
                           lat, lon, 0.1, f"r{i}"))
        return out

    def test_random_regions_match_brute_force(self):
        rng = random.Random(7)
        regions = [(0.0, 0.0), (40.7, -74.0), (-33.9, 151.2), (60.0, 5.0),
                   (80.0, 20.0), (89.99, 0.0), (-89.99, 45.0), (0.0, 179.999),
                   (65.0, -179.998), (-10.0, 180.0)]
        total = 0
        for lat0, lon0 in regions:
            for _ in range(3):
                total += len(self.check(self.cluster(rng, 120, lat0, lon0, 0.01, 900)))
        self.assertGreater(total, 100, "fixture too sparse to exercise the covering")

    def test_cell_and_bin_boundaries(self):
        # Pairs straddle lat-band edges, lon-cell edges, the dateline and time-bin edges.
        band = P.band_deg
        fixes, k = [], 0
        for b in (0, 1, 250, 9000, 19000, 19990):
            edge = -90.0 + b * band
            if edge > 90.0:
                continue
            for dlat in (-0.4, 0.4):
                for lon in (-180.0, -179.9999, 0.0, 179.9999, 12.345):
                    for t in (299, 300, 301, 599.5):
                        fixes.append(Fix(k % 7 + 1, t, max(-90, min(90, edge + dlat * band)),
                                         lon, 0.0, f"e{k}"))
                        k += 1
        self.assertGreater(len(self.check(fixes)), 50)

    def test_tolerance_wider_than_bin(self):
        p = ClosePairParams.from_config(dict(CFG, encounter_time_tolerance_seconds=700))
        rng = random.Random(11)
        self.check(self.cluster(rng, 150, 30.0, -80.0, 0.01, 4000), p)

    def test_larger_radius(self):
        p = ClosePairParams.from_config(dict(CFG, encounter_max_meters=5000))
        rng = random.Random(3)
        self.check(self.cluster(rng, 150, 70.0, 179.99, 0.05, 900), p)


class TestExactFilters(unittest.TestCase):
    def pair(self, dist_m=100.0, dt=0, sog_b=0.2, mmsi_b=2):
        a = Fix(9, 1000, 10.0, 20.0, 0.2, "a")
        b = Fix(mmsi_b, 1000 + dt, 10.0 + dist_m * DEG_PER_M, 20.0, sog_b, "b")
        eligible, _ = screen_fixes([a, b], P)
        return exact_contacts(eligible, P)[0]

    def test_distance_is_inclusive_at_limit(self):
        self.assertEqual(len(self.pair(dist_m=499.999)), 1)
        self.assertEqual(len(self.pair(dist_m=500.01)), 0)

    def test_time_tolerance_is_inclusive(self):
        self.assertEqual(len(self.pair(dt=60)), 1)
        self.assertEqual(len(self.pair(dt=-60)), 1)
        self.assertEqual(len(self.pair(dt=61)), 0)

    def test_slow_filter_applies_to_both(self):
        self.assertEqual(len(self.pair(sog_b=1.0)), 1)
        self.assertEqual(len(self.pair(sog_b=1.5)), 0)

    def test_same_mmsi_is_never_a_pair(self):
        self.assertEqual(len(self.pair(mmsi_b=9)), 0)

    def test_pairs_are_canonical(self):
        (c,) = self.pair()
        self.assertEqual((c.mmsi_a, c.mmsi_b), (2, 9))
        self.assertEqual((c.row_a, c.row_b), ("b", "a"))
        self.assertLessEqual(c.start, c.end)


class TestStitching(unittest.TestCase):
    def run_pair(self, *spans, step=60):
        fixes = []
        for i, (t0, t1) in enumerate(spans):
            fixes += track(1, 0.0, 0.0, t0, t1, step, f"a{i}_")
            fixes += track(2, 0.0, 0.001, t0, t1, step, f"b{i}_")
        contacts, _ = exact_contacts(fixes, P)
        return stitch_contacts(contacts, P)

    def test_exact_min_span_is_a_candidate(self):
        (seg,) = self.run_pair((0, 7200))
        self.assertEqual(seg.status, "candidate")
        self.assertEqual(seg.end - seg.start, 7200)
        self.assertEqual(seg.port_context, "unknown")

    def test_short_span_is_retained_not_promoted(self):
        (seg,) = self.run_pair((0, 7140))
        self.assertEqual(seg.status, "below_min_span")

    def test_gap_at_limit_merges(self):
        (seg,) = self.run_pair((0, 3600), (3900, 7200))  # 300 s between contacts
        self.assertEqual(seg.status, "candidate")
        self.assertEqual(seg.max_gap_s, 300)

    def test_gap_over_limit_breaks_contact(self):
        segs = self.run_pair((0, 3600), (3901, 7200))
        self.assertEqual([s.status for s in segs], ["below_min_span", "below_min_span"])

    def test_two_short_contacts_hours_apart_stay_separate(self):
        segs = self.run_pair((0, 3600), (3 * 3600, 4 * 3600))
        self.assertEqual(len(segs), 2)
        self.assertTrue(all(s.status == "below_min_span" for s in segs))

    def test_sparse_samples_do_not_bridge(self):
        # Close every sample, but samples are 10 min apart: no contact may be assumed between.
        segs = self.run_pair((0, 3 * 3600), step=600)
        self.assertTrue(all(s.status == "below_min_span" for s in segs))
        self.assertEqual(len(segs), 19)

    def test_distinct_pairs_never_merge(self):
        fixes = (track(1, 0.0, 0.0, 0, 7200, 60, "a") + track(2, 0.0, 0.001, 0, 3600, 60, "b")
                 + track(3, 0.0, -0.004, 3660, 7200, 60, "c"))  # ~556 m from 2: not a pair
        segs = stitch_contacts(exact_contacts(fixes, P)[0], P)
        self.assertEqual(sorted((s.mmsi_a, s.mmsi_b, s.status) for s in segs),
                         [(1, 2, "below_min_span"), (1, 3, "below_min_span")])


class TestBoundaryState(unittest.TestCase):
    DAY = 86400

    def fixtures(self):
        # Pair 1-2 meets across midnight (22:30 -> 01:30); 3-4 meets once at the boundary;
        # 5-6 is close only before midnight for 2h30 and closes inside day 1.
        f = track(1, 5.0, 5.0, self.DAY - 5400, self.DAY + 5400, 60, "a")
        f += track(2, 5.0, 5.001, self.DAY - 5400, self.DAY + 5400, 60, "b")
        f += [Fix(3, self.DAY - 10, -20.0, 100.0, 0.1, "c"),
              Fix(4, self.DAY + 20, -20.0, 100.0, 0.1, "d")]
        f += track(5, 50.0, -170.0, 40000, 49000, 60, "e")
        f += track(6, 50.0, -170.001, 40000, 49000, 60, "g")
        return f

    def single_pass(self, fixes):
        segs, carry, _, _ = extract_window(fixes, P, 0, 2 * self.DAY, None)
        return segs + list(carry.open_segments)

    def windowed(self, fixes):
        out, carry = [], None
        for start in (0, self.DAY):
            inside = [f for f in fixes if start <= f.t < start + self.DAY]
            segs, carry, _, _ = extract_window(inside, P, start, start + self.DAY, carry)
            out += segs
        return out + list(carry.open_segments)

    @staticmethod
    def key(segs):
        return sorted((s.mmsi_a, s.mmsi_b, s.start, s.end, s.n_contacts, s.status) for s in segs)

    def test_windowed_equals_single_pass(self):
        fixes = self.fixtures()
        self.assertEqual(self.key(self.windowed(fixes)), self.key(self.single_pass(fixes)))

    def test_cross_midnight_encounter_is_one_segment(self):
        segs = [s for s in self.windowed(self.fixtures()) if s.mmsi_a == 1]
        self.assertEqual(len(segs), 1)
        self.assertEqual(segs[0].end - segs[0].start, 10800)

    def test_boundary_straddling_contact_counted_once(self):
        segs = [s for s in self.windowed(self.fixtures()) if s.mmsi_a == 3]
        self.assertEqual(len(segs), 1)
        self.assertEqual(segs[0].n_contacts, 1)

    def test_segment_near_window_end_is_open_not_final(self):
        fixes = [f for f in self.fixtures() if f.t < self.DAY]
        segs, carry, _, _ = extract_window(fixes, P, 0, self.DAY, None)
        # 1-2 is still in contact at midnight; 3-4 has no contact yet (4 reports after it).
        self.assertEqual({s.mmsi_a for s in carry.open_segments}, {1})
        self.assertEqual([f.row_id for f in carry.tail_fixes if f.mmsi == 3], ["c"])
        self.assertTrue(all(s.status == "open" for s in carry.open_segments))
        closed = [s for s in segs if s.mmsi_a == 5]
        self.assertEqual([s.status for s in closed], ["candidate"])

    def test_fix_outside_window_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "outside window"):
            extract_window([Fix(1, self.DAY, 0, 0, 0.1, "x")], P, 0, self.DAY, None)

    def test_carry_must_match_window(self):
        _, carry, _, _ = extract_window([], P, 0, self.DAY, None)
        with self.assertRaisesRegex(ValueError, "carry"):
            extract_window([], P, 2 * self.DAY, 3 * self.DAY, carry)

    def test_audit_rows_reported_per_window(self):
        fixes = [Fix(1, 10, 0, 0, 9.0, "fast"), Fix(2, 10, 0, 0, 0.1, "slow")]
        _, _, _, audit = extract_window(fixes, P, 0, self.DAY, WindowCarry.empty(0))
        self.assertEqual(audit, [("fast", "sog_above_max")])


class TestDenseBuckets(unittest.TestCase):
    def test_crowded_bucket_is_complete_and_profiled(self):
        rng = random.Random(5)
        n = 200
        fixes = [Fix(i + 1, rng.uniform(0, 30), 25.0 + rng.uniform(0, 1e-4),
                     -90.0 + rng.uniform(0, 1e-4), 0.1, f"d{i}") for i in range(n)]
        pairs, profile = candidate_pairs(fixes, P)
        self.assertEqual(len(pairs), n * (n - 1) // 2)  # nothing capped or sampled
        self.assertEqual(profile["n_fixes"], n)
        self.assertEqual(profile["max_bucket_size"], n)
        self.assertEqual(sum(profile["bucket_size_hist"].values()), profile["n_buckets"])
        self.assertGreaterEqual(profile["comparisons"], len(pairs))
        self.assertEqual(profile["candidate_pairs"], len(pairs))
        contacts, cprofile = exact_contacts(fixes, P)
        self.assertEqual(len(contacts), n * (n - 1) // 2)
        self.assertEqual(cprofile["exact_contacts"], len(contacts))


if __name__ == "__main__":
    unittest.main()
