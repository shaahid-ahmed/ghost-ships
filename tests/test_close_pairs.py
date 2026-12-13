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
    fix_from_position, screen_fixes, stitch_contacts,
)
from ghost_ships.ingest.validation import HEADER
from ghost_ships.lake.bronze import adapt_row, position_view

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


class TestCoverDecision(unittest.TestCase):
    """PO decision on #8: GS-07 uses an equivalent conservative cover, not H3."""
    ROOT = os.path.join(os.path.dirname(__file__), "..")

    def read(self, rel):
        with open(os.path.join(self.ROOT, rel), encoding="utf-8") as fh:
            return fh.read()

    def test_h3_resolution_is_not_read_by_gs07(self):
        fixes = (track("367000001", 40.5, -74.0, 0, 600, 30, "a") +
                 track("367000002", 40.5 + 100 * DEG_PER_M, -74.0, 15, 615, 30, "b"))
        want = as_rowsets(exact_contacts(fixes, P)[0])
        self.assertTrue(want)
        for res in (0, 7, 15, "not-a-number"):
            with self.subTest(h3_resolution=res):
                p = ClosePairParams.from_config(dict(CFG, h3_resolution=res))
                self.assertEqual(p, P)
                self.assertEqual(as_rowsets(exact_contacts(fixes, p)[0]), want)

    def test_docs_record_the_cover_decision_and_keep_the_shared_key(self):
        import json
        import re
        wording = "H3 or an equivalent conservative cover, with brute-force parity"
        tasks = {t["id"]: t for t in json.loads(self.read("docs/tasks.json"))}
        self.assertIn(wording, tasks["GS-07"]["acceptance"])
        self.assertNotIn("derive H3 in GS-07", tasks["GS-07"]["acceptance"])
        line = next(l for l in self.read("configs/config.yaml").splitlines()
                    if l.startswith("h3_resolution:"))
        self.assertRegex(line, r"^h3_resolution: 7 #")  # annotated, not removed
        self.assertIn("not read by GS-07", line)
        row = next(l for l in self.read("docs/thresholds.md").splitlines()
                   if l.startswith("| `h3_resolution` |"))
        self.assertIn("Not read by GS-07", row)
        contract = self.read("docs/silver_positions_contract.md")
        self.assertNotIn("using `h3_resolution` from config", contract)
        self.assertRegex(self.read("PLAN.md"), re.escape("H3 or an equivalent conservative cover"))

    def test_gs05_handoff_does_not_claim_literal_h3(self):
        # PO on #8: the GS-05 sentence must match the accepted cover; GS-05 status is untouched.
        import json
        tasks = {t["id"]: t for t in json.loads(self.read("docs/tasks.json"))}
        gs05 = tasks["GS-05"]["acceptance"]
        self.assertNotIn("H3 is derived in GS-07", gs05)
        self.assertIn("The spatial cover (H3 or an equivalent) is derived in GS-07, "
                      "not persisted by GS-05.", gs05)
        self.assertEqual(tasks["GS-05"]["status"], "completed")
        self.assertNotIn("H3 is derived in GS-07", self.read("docs/execution_board.md"))
        line = next(l for l in self.read("configs/config.yaml").splitlines()
                    if l.startswith("partition_cols:"))
        self.assertNotIn("H3 is a column", line)

    def test_gs07_completion_is_recorded_everywhere_with_its_limits(self):
        # Completion PR: tasks.json, board, progress and README must agree, and the record
        # must keep the limits that stop it reading as a detector-accuracy or full-year claim.
        import json
        tasks = {t["id"]: t for t in json.loads(self.read("docs/tasks.json"))}
        self.assertEqual(tasks["GS-07"]["status"], "completed")
        status = next(l for l in self.read("docs/execution_board.md").splitlines()
                      if l.startswith("Status (from `tasks.json`)"))
        done, _, rest = status.partition("completed")
        self.assertIn("GS-07", done)
        self.assertNotIn("GS-07", rest)
        progress = self.read("docs/implementation_progress.md")
        self.assertIn("## GS-07 — completed (T2)", progress)
        self.assertNotIn("## GS-07 — in progress", progress)
        row = next(l for l in self.read("README.md").splitlines()
                   if l.startswith("| Close-pair extraction (GS-07) |"))
        self.assertIn("**Completed", row)
        self.assertNotIn("**In progress**", row)
        for limit in ("not a measure of detector accuracy", "One region and day",
                      "port context is `unknown`"):
            self.assertIn(limit, row)
        self.assertIn("not that the detector is accurate", progress)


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
        # Missing speed is kept: it can only make an `unknown` contact, never a confident one.
        self.assertEqual({f.row_id for f in eligible}, {"ok", "sog_at_limit", "nosog", "nansog"})
        self.assertIsNone(next(f for f in eligible if f.row_id == "nansog").sog)
        reasons = dict(audit)
        self.assertEqual(reasons["fast"], "sog_above_max")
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


class TestUnknownEvidence(unittest.TestCase):
    """Contract (docs/silver_positions_contract.md): conflicts and missing SOG are unknown."""

    def pair_fixes(self, t0, t1, *, sog_b=0.2, conflict_b=False, step=60):
        a = track(1, 0.0, 0.0, t0, t1, step, "a")
        b = [f._replace(sog=sog_b, same_time_conflict=conflict_b)
             for f in track(2, 0.0, 0.001, t0, t1, step, "b")]
        return a + b

    def test_missing_sog_gives_unknown_contact_not_confident(self):
        contacts, _ = exact_contacts(self.pair_fixes(0, 7200, sog_b=None), P)
        self.assertTrue(contacts)
        self.assertTrue(all(c.evidence == "unknown" for c in contacts))
        self.assertTrue(all("sog_missing" in c.reasons for c in contacts))
        (seg,) = stitch_contacts(contacts, P)
        self.assertEqual(seg.status, "unknown")  # 2 h of proximity, but never a candidate
        self.assertEqual(seg.evidence, "unknown")

    def test_same_time_conflict_gives_unknown_contact(self):
        contacts, _ = exact_contacts(self.pair_fixes(0, 7200, conflict_b=True), P)
        self.assertTrue(all(c.evidence == "unknown" for c in contacts))
        self.assertTrue(all("same_time_conflict" in c.reasons for c in contacts))
        self.assertEqual([s.status for s in stitch_contacts(contacts, P)], ["unknown"])

    def test_known_fast_speed_still_excludes_even_with_missing_partner_sog(self):
        a = [f._replace(sog=None) for f in track(1, 0.0, 0.0, 0, 600, 60, "a")]
        b = [f._replace(sog=5.0) for f in track(2, 0.0, 0.001, 0, 600, 60, "b")]
        eligible, audit = screen_fixes(a + b, P)
        self.assertEqual(exact_contacts(eligible, P)[0], [])
        self.assertEqual(len(audit), len(b))

    def test_unknown_contacts_never_bridge_confident_segments(self):
        # Confident 0-1h, missing SOG 1h-2h, confident 2h-3h: three separate segments.
        fixes = self.pair_fixes(0, 3600) + self.pair_fixes(7200, 10800)
        mid = self.pair_fixes(3660, 7140, sog_b=None)
        fixes += [f._replace(row_id=f"m{f.row_id}") for f in mid]
        segs = stitch_contacts(exact_contacts(fixes, P)[0], P)
        got = sorted((s.evidence, s.status, s.start) for s in segs)
        self.assertEqual([g[:2] for g in got], [("confident", "below_min_span"),
                                                ("confident", "below_min_span"),
                                                ("unknown", "unknown")])

    def test_unknown_state_carries_across_windows(self):
        day = 86400
        fixes = self.pair_fixes(day - 3600, day + 3600, sog_b=None)
        segs, carry, _, _ = extract_window([f for f in fixes if f.t < day], P, 0, day, None)
        self.assertEqual([(s.evidence, s.status) for s in carry.open_segments],
                         [("unknown", "open")])
        segs2, carry2, _, _ = extract_window([f for f in fixes if f.t >= day], P, day,
                                             2 * day, carry)
        (seg,) = segs2
        self.assertEqual((seg.status, seg.end - seg.start), ("unknown", 7200))
        self.assertEqual(carry2.open_segments, ())

    def test_brute_force_parity_with_mixed_evidence(self):
        rng = random.Random(21)
        fixes = [Fix(rng.randint(1, 40), rng.uniform(0, 900), 45 + rng.uniform(0, 0.01),
                     -60 + rng.uniform(0, 0.01), rng.choice([0.1, 0.9, None]), f"x{i}",
                     rng.random() < 0.2) for i in range(150)]
        contacts, _ = exact_contacts(fixes, P)
        self.assertEqual(as_rowsets(contacts), brute_force(fixes, P))
        for c in contacts:
            self.assertEqual(c.evidence == "unknown", bool(c.reasons))


class TestSilverContractAdapter(unittest.TestCase):
    """End to end from GS-05's in-memory position_view (PR #28) into close-pair fixes."""

    def record(self, ordinal, mmsi, time, lat, lon, sog, conflict=False):
        raw = dict.fromkeys(HEADER, "")
        raw.update(mmsi=mmsi, base_date_time=f"2024-01-02 {time}", latitude=str(lat),
                   longitude=str(lon), sog=sog, transceiver="A")
        ev = adapt_row([raw[k] for k in HEADER], source_date="2024-01-02",
                       source_sha256="a" * 64, ordinal=ordinal)
        return position_view(ev, source_snapshot="b" * 64,
                             source_file="ais-2024-01-02.csv.zst",
                             same_time_conflict=conflict, duplicate_multiplicity=1)

    def test_maps_contract_fields(self):
        rec = self.record(1, "368219290", "00:01:30", 29.37603, -94.8712, "0.0")
        fix = fix_from_position(rec)
        self.assertEqual(fix.mmsi, "368219290")  # never numeric
        self.assertEqual(fix.t, 1704153690.0)  # 2024-01-02T00:01:30Z
        self.assertEqual((fix.lat, fix.lon, fix.sog), (29.37603, -94.8712, 0.0))
        self.assertEqual(fix.row_id, rec["source_row_key"])
        self.assertFalse(fix.same_time_conflict)

    def test_null_sog_and_conflict_flow_through(self):
        rec = self.record(2, "368219290", "00:00:00", 29.0, -94.0, "", conflict=True)
        fix = fix_from_position(rec)
        self.assertIsNone(fix.sog)
        self.assertTrue(fix.same_time_conflict)

    def test_rejects_rows_outside_contract(self):
        rec = self.record(1, "368219290", "00:00:00", 29.0, -94.0, "0.0")
        for bad in ({"event_time_utc": "2024-01-02 00:00:00"},  # not canonical UTC ...Z
                    {"mmsi": 368219290}, {"same_time_conflict": None},
                    {"latitude": None}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                fix_from_position(dict(rec, **bad))
        missing = {k: v for k, v in rec.items() if k != "sog_knots"}
        with self.assertRaises(ValueError):
            fix_from_position(missing)

    def test_contract_rows_produce_contacts(self):
        recs = [self.record(1, "368000001", "00:00:00", 29.0, -94.0, "0.1"),
                self.record(2, "368000002", "00:00:30", 29.001, -94.0, "0.2"),
                self.record(3, "368000003", "00:00:10", 29.0005, -94.0, "")]
        contacts, _ = exact_contacts([fix_from_position(r) for r in recs], P)
        got = {(c.mmsi_a, c.mmsi_b): c.evidence for c in contacts}
        self.assertEqual(got, {("368000001", "368000002"): "confident",
                               ("368000001", "368000003"): "unknown",
                               ("368000002", "368000003"): "unknown"})


class TestTemporalSupport(unittest.TestCase):
    """PR #29 review: report-time tolerance must never count as observed duration."""

    @staticmethod
    def fixes(times_a, times_b):
        return ([Fix(1, t, 0.0, 0.0, 0.2, f"a{t}") for t in times_a]
                + [Fix(2, t, 0.0, 0.001, 0.2, f"b{t}") for t in times_b])

    def segs(self, times_a, times_b):
        return stitch_contacts(exact_contacts(self.fixes(times_a, times_b), P)[0], P)

    def test_reviewer_counterexample_splits(self):
        # A@0/B@60 and A@360/B@420: each vessel unobserved for 360 s > 300 s.
        segs = self.segs([0, 360], [60, 420])
        self.assertEqual(len(segs), 2)

    def test_async_gap_exactly_at_limit_merges(self):
        (seg,) = self.segs([0, 300], [30, 270])  # bound = 300 - 0
        self.assertEqual(seg.max_gap_s, 300)

    def test_async_gap_one_second_over_limit_splits(self):
        self.assertEqual(len(self.segs([0, 301], [30, 271])), 2)  # bound = 301 - 0

    def test_async_span_below_two_hours_is_not_promoted(self):
        # B lags A by 30 s; the old [min, max] interval reported 7230 s and promoted it.
        (seg,) = self.segs(range(0, 7201, 60), range(30, 7231, 60))
        self.assertEqual((seg.supported_start, seg.supported_end), (30, 7200))
        self.assertEqual(seg.status, "below_min_span")

    def test_async_span_exactly_two_hours_is_candidate(self):
        (seg,) = self.segs(range(0, 7261, 60), range(30, 7231, 60))
        self.assertEqual(seg.supported_end - seg.supported_start, 7200)
        self.assertEqual(seg.status, "candidate")

    def test_single_contact_has_zero_supported_span(self):
        (seg,) = self.segs([0], [60])
        self.assertEqual(seg.supported_span_s, 0)
        self.assertEqual((seg.start, seg.end), (0, 60))  # evidence extent kept separately


class TestShortWindows(unittest.TestCase):
    """PR #29 review: windows shorter than the tolerance must not lose carried fixes."""

    P700 = ClosePairParams.from_config(dict(CFG, encounter_time_tolerance_seconds=700))

    def run_windows(self, fixes, p, width, end):
        out, carry = [], None
        for start in range(0, end, width):
            inside = [f for f in fixes if start <= f.t < start + width]
            segs, carry, _, _ = extract_window(inside, p, start, start + width, carry)
            out += segs
        return out + list(carry.open_segments)

    @staticmethod
    def key(segs):
        return sorted((s.mmsi_a, s.mmsi_b, s.start, s.end, s.supported_start,
                       s.supported_end, s.n_contacts, s.status, s.evidence) for s in segs)

    def test_reviewer_counterexample_across_empty_window(self):
        fixes = [Fix(1, 299, 0.0, 0.0, 0.1, "a"), Fix(2, 601, 0.0, 0.0, 0.1, "b")]
        self.assertEqual(len(exact_contacts(fixes, self.P700)[0]), 1)
        segs = self.run_windows(fixes, self.P700, 300, 900)
        self.assertEqual(sum(s.n_contacts for s in segs), 1)

    def test_random_multi_window_parity(self):
        rng = random.Random(29)
        for p, width in ((self.P700, 250), (self.P700, 300), (P, 45), (P, 600)):
            fixes = [Fix(rng.randint(1, 25), float(rng.randint(0, 2999)),
                         10 + rng.uniform(0, 0.006), 20 + rng.uniform(0, 0.006),
                         rng.choice([0.1, 0.5, None]), f"w{i}", rng.random() < 0.1)
                     for i in range(160)]
            end = width * math.ceil(3000 / width)  # both runs must end at the same instant
            single, carry, _, _ = extract_window(fixes, p, 0, end, None)
            whole = single + list(carry.open_segments)
            with self.subTest(tol=p.time_tolerance_s, width=width):
                self.assertEqual(self.key(self.run_windows(fixes, p, width, end)),
                                 self.key(whole))


class TestSilverContractValidation(TestSilverContractAdapter):
    """PR #29 review: identity and provenance fields are validated at the boundary."""

    def test_rejects_malformed_identity_and_provenance(self):
        rec = self.record(1, "368219290", "00:00:00", 29.0, -94.0, "0.0")
        bad_values = {
            "mmsi": ["abc", "36821929", "3682192901", " 368219290", ""],
            "source_row_key": [None, "xyz", "A" * 64, "a" * 63],
            "source_snapshot": [None, "b" * 63, "B" * 64],
            "source_sha256": [None, "z" * 64],
            "schema_version": [None, ""],
            "date": ["2024-01-03", None],
            "duplicate_multiplicity": [0, None, True],
            "qc_flags": [None, "sog:missing"],
        }
        for field_name, values in bad_values.items():
            for v in values:
                with self.subTest(field=field_name, value=v), self.assertRaises(ValueError):
                    fix_from_position(dict(rec, **{field_name: v}))

    def test_every_contract_column_is_required(self):
        rec = self.record(1, "368219290", "00:00:00", 29.0, -94.0, "0.0")
        for k in rec:
            with self.subTest(missing=k), self.assertRaises(ValueError):
                fix_from_position({x: v for x, v in rec.items() if x != k})

    def test_snapshot_is_kept_for_traceability(self):
        rec = self.record(1, "368219290", "00:00:00", 29.0, -94.0, "0.0")
        self.assertEqual(fix_from_position(rec).source_snapshot, "b" * 64)


class TestSourceDayProvenance(TestSilverContractAdapter):
    """PR #29 second review: source_date and source_file name the same real NOAA day."""

    def test_rejects_source_date_file_disagreement(self):
        rec = self.record(1, "368219290", "00:00:00", 29.0, -94.0, "0.0")
        for sd, sf in [("2024-01-03", "ais-2024-01-02.csv.zst"),
                       ("2024-01-02", "ais-2024-01-03.csv.zst"),
                       ("2023-01-02", "ais-2024-01-02.csv.zst")]:
            with self.subTest(source_date=sd, source_file=sf), self.assertRaises(ValueError):
                fix_from_position(dict(rec, source_date=sd, source_file=sf))

    def test_rejects_impossible_calendar_days(self):
        rec = self.record(1, "368219290", "00:00:00", 29.0, -94.0, "0.0")
        for day in ["2024-99-99", "2024-02-30", "2023-02-29", "2024-13-01", "2024-00-10"]:
            with self.subTest(day=day), self.assertRaises(ValueError):
                fix_from_position(dict(rec, source_date=day, source_file=f"ais-{day}.csv.zst"))

    def test_rejects_malformed_source_day_text(self):
        rec = self.record(1, "368219290", "00:00:00", 29.0, -94.0, "0.0")
        for sd, sf in [("20240102", "ais-20240102.csv.zst"),
                       ("2024-1-2", "ais-2024-1-2.csv.zst"),
                       (None, "ais-2024-01-02.csv.zst"),
                       ("2024-01-02", "dir/ais-2024-01-02.csv.zst"),
                       ("2024-01-02", None)]:
            with self.subTest(source_date=sd, source_file=sf), self.assertRaises(ValueError):
                fix_from_position(dict(rec, source_date=sd, source_file=sf))

    def test_leap_day_source_is_accepted(self):
        rec = self.record(1, "368219290", "00:00:00", 29.0, -94.0, "0.0")
        fix_from_position(dict(rec, source_date="2024-02-29",
                               source_file="ais-2024-02-29.csv.zst"))

    def test_source_day_may_differ_from_event_day(self):
        # Source-day/timestamp mismatch is evidence to preserve, not a contract violation.
        rec = self.record(1, "368219290", "00:00:00", 29.0, -94.0, "0.0")
        self.assertEqual(rec["date"], "2024-01-02")
        fix = fix_from_position(dict(rec, source_date="2024-01-01",
                                     source_file="ais-2024-01-01.csv.zst"))
        self.assertEqual(fix.t, 1704153600.0)  # still keyed to event_time_utc


if __name__ == "__main__":
    unittest.main()
