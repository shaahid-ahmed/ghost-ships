"""GS-07 one-day close-pair run over contiguous windows: pure Python, no Spark.

Synthetic fixes only. The Spark reader that feeds these functions is tested separately in
tests/test_close_pairs_silver.py (hosted spark-parity job).
"""
import json
import math
from pathlib import Path
import random
import re
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.common.geo import EARTH_M, haversine_m  # noqa: E402
from ghost_ships.detectors import close_pairs as cp  # noqa: E402
from ghost_ships.detectors import close_pairs_day as cpd  # noqa: E402
from ghost_ships.detectors import q1_pilot as q1  # noqa: E402
from ghost_ships.detectors.close_pairs import Fix  # noqa: E402

P = cp.ClosePairParams.from_config(q1.load_thresholds(ROOT / "configs/config.yaml"))
DAY0 = 1704153600  # 2024-01-02T00:00:00Z
DAY1 = DAY0 + 86400
REGION = q1.Region("ny_bight", **q1.REGIONS["ny_bight"], margin_km=0)
DEG_PER_M = math.degrees(1.0 / EARTH_M)


def track(mmsi, lat, lon, t0, t1, step, prefix, sog=0.2, dlat=0.0):
    return [Fix(mmsi=mmsi, t=float(t), lat=lat + dlat * i, lon=lon, sog=sog,
                row_id=f"{prefix}{t}", source_snapshot="s" * 64)
            for i, t in enumerate(range(t0, t1 + 1, step))]


def side_by_side(t0, t1, step=60, lat=40.5, lon=-74.0, sep_m=150, a="367000001", b="367000002"):
    return (track(a, lat, lon, t0, t1, step, f"{a}-") +
            track(b, lat + sep_m * DEG_PER_M, lon, t0, t1, step, f"{b}-"))


def key(s):
    return (s.mmsi_a, s.mmsi_b, s.start, s.end, s.status, s.evidence, s.n_contacts,
            s.unknown_reasons, s.contact_rows)


class TestSelectionBox(unittest.TestCase):
    def test_box_contains_the_region_widened_by_the_contact_radius(self):
        box = cpd.selection_box(REGION, P)
        for edge_lat, edge_lon, dlat, dlon in (
                (REGION.north, -73.8, 1, 0), (REGION.south, -73.8, -1, 0),
                (40.5, REGION.east, 0, 1), (40.5, REGION.west, 0, -1),
                (REGION.north, REGION.east, 1, 1)):
            # A point max_meters beyond the edge, along the meridian or the edge's parallel.
            lat = edge_lat + dlat * P.max_meters * DEG_PER_M
            lon = edge_lon + dlon * P.max_meters * DEG_PER_M / math.cos(math.radians(edge_lat))
            self.assertGreaterEqual(haversine_m(edge_lat, edge_lon, lat, lon), P.max_meters * 0.999)
            self.assertTrue(cpd.in_box(box, lat, lon), (lat, lon))
        self.assertFalse(cpd.in_box(box, REGION.north + 0.1, -73.8))

    def test_core_is_the_unwidened_region(self):
        self.assertTrue(cpd.in_box(cpd.core_box(REGION), 40.5, -73.8))
        self.assertFalse(cpd.in_box(cpd.core_box(REGION), REGION.north + 1e-6, -73.8))


class TestSogEligibility(unittest.TestCase):
    """The Spark filter mirrors this predicate; it must equal screen_fixes eligibility."""

    def test_matches_screen_fixes_for_every_kind_of_value(self):
        values = [None, float("nan"), float("inf"), -float("inf"), -0.1, 0.0, 0.5,
                  P.max_knots, P.max_knots + 1e-9, 1.5, 102.3]
        for sog in values:
            f = Fix("367000001", 0.0, 40.5, -74.0, sog, "r")
            eligible, _ = cp.screen_fixes([f], P)
            with self.subTest(sog=sog):
                self.assertEqual(cpd.sog_eligible(sog, P.max_knots), bool(eligible))


class TestRunDay(unittest.TestCase):
    def fixes(self):
        fx = side_by_side(DAY0 + 3600, DAY0 + 4 * 3600)                     # 3 h candidate
        fx += side_by_side(DAY0 + 10 * 3600, DAY0 + 10 * 3600 + 1800,         # too short
                           a="367000003", b="367000004")
        fx += side_by_side(DAY1 - 5400, DAY1 - 60, a="367000005", b="367000006")  # open at day end
        fx += track("367000007", 40.6, -73.9, DAY0, DAY1 - 1, 900, "lone-")  # no partner
        return fx

    def test_window_size_does_not_change_the_result(self):
        fx = self.fixes()
        whole = cpd.run_day(fx, P, DAY0, window_s=86400)
        for w in (3600, 7 * 60, 6 * 3600, 5000):
            with self.subTest(window_s=w):
                got = cpd.run_day(fx, P, DAY0, window_s=w)
                self.assertEqual(sorted(map(key, got["segments"])), sorted(map(key, whole["segments"])))

    def test_statuses_including_open_at_day_end(self):
        segs = cpd.run_day(self.fixes(), P, DAY0, window_s=3600)["segments"]
        by_pair = {}
        for s in segs:
            by_pair.setdefault((s.mmsi_a, s.mmsi_b), []).append(s.status)
        self.assertIn("candidate", by_pair[("367000001", "367000002")])
        self.assertEqual(by_pair[("367000003", "367000004")], ["below_min_span"])
        self.assertEqual(by_pair[("367000005", "367000006")], ["open"])  # right-censored, kept
        self.assertNotIn("367000007", {m for pair in by_pair for m in pair})

    def test_profiles_cover_every_window_and_are_never_capped(self):
        run = cpd.run_day(self.fixes(), P, DAY0, window_s=3600)
        self.assertEqual(len(run["profiles"]), 24)
        self.assertEqual(run["profiles"][0]["window_start"], DAY0)
        self.assertEqual(run["profiles"][-1]["window_end"], DAY1)
        self.assertGreaterEqual(run["max_bucket_size"], 2)

    def test_last_window_is_clipped_to_the_day(self):
        run = cpd.run_day(self.fixes(), P, DAY0, window_s=5000)
        self.assertEqual(run["profiles"][-1]["window_end"], DAY1)

    def test_rejects_fixes_outside_the_day_and_bad_windows(self):
        with self.assertRaisesRegex(ValueError, "outside"):
            cpd.run_day(track("367000001", 40.5, -74.0, DAY1, DAY1, 60, "x"), P, DAY0, window_s=3600)
        for w in (0, -60, 1.5, True):
            with self.subTest(window_s=w), self.assertRaisesRegex(ValueError, "window_s"):
                cpd.run_day([], P, DAY0, window_s=w)

    def test_prefiltering_on_sog_does_not_change_the_result(self):
        fx = self.fixes()
        fx += side_by_side(DAY0 + 15 * 3600, DAY0 + 18 * 3600, a="367000008", b="367000009")
        fx = [f._replace(sog=5.0) if f.mmsi == "367000008" and int(f.t) % 300 == 0 else f for f in fx]
        fx = [f._replace(sog=None) if f.mmsi == "367000009" and int(f.t) % 420 == 0 else f for f in fx]
        kept = [f for f in fx if cpd.sog_eligible(f.sog, P.max_knots)]
        self.assertLess(len(kept), len(fx))
        a = cpd.run_day(fx, P, DAY0, window_s=3600)["segments"]
        b = cpd.run_day(kept, P, DAY0, window_s=3600)["segments"]
        self.assertEqual(sorted(map(key, a)), sorted(map(key, b)))


class TestParity(unittest.TestCase):
    def dense(self, n=400, seed=7):
        rng = random.Random(seed)
        t0 = DAY0 + 3600
        return [Fix(f"36700{rng.randrange(60):04d}", float(t0 + rng.randrange(900)),
                    40.5 + rng.uniform(0, 0.01), -74.0 + rng.uniform(0, 0.013),
                    rng.choice([None, 0.1, 0.5, 3.0]), f"r{i}")
                for i in range(n)]

    def test_bucketed_contacts_equal_brute_force_on_dense_fixes(self):
        fx = self.dense()
        r = cpd.parity_window(fx, P, DAY0 + 3600, DAY0 + 3600 + 900, max_fixes=1000)
        self.assertTrue(r["equal"], r)
        self.assertGreater(r["brute_force_contacts"], 50)
        self.assertEqual(r["missing"], 0)
        self.assertEqual(r["extra"], 0)
        self.assertEqual(r["n_fixes"], len(fx))

    def test_reports_a_covering_that_misses_contacts(self):
        fx = self.dense()
        real = cpd._bucketed
        cpd._bucketed = lambda f, p: set(list(real(f, p))[1:])
        try:
            r = cpd.parity_window(fx, P, DAY0 + 3600, DAY0 + 3600 + 900, max_fixes=1000)
        finally:
            cpd._bucketed = real
        self.assertFalse(r["equal"])
        self.assertEqual(r["missing"], 1)

    def test_window_selects_only_its_fixes(self):
        fx = self.dense() + side_by_side(DAY0 + 7200, DAY0 + 7800)
        r = cpd.parity_window(fx, P, DAY0 + 7200, DAY0 + 7800, max_fixes=1000)
        self.assertEqual(r["n_fixes"], 20)  # half-open: the fixes at exactly +7800 s are excluded
        self.assertTrue(r["equal"])

    def test_oversized_window_fails_closed(self):
        with self.assertRaisesRegex(ValueError, "max_fixes"):
            cpd.parity_window(self.dense(), P, DAY0, DAY1, max_fixes=100)

    def test_busiest_window_is_deterministic(self):
        fx = side_by_side(DAY0 + 7200, DAY0 + 7800, step=30) + side_by_side(DAY0 + 3600, DAY0 + 4200)
        self.assertEqual(cpd.busiest_window(fx, DAY0, 600), DAY0 + 7200)
        self.assertEqual(cpd.busiest_window([], DAY0, 600), DAY0)
        tie = side_by_side(DAY0 + 600, DAY0 + 1140) + side_by_side(DAY0 + 3000, DAY0 + 3540)
        self.assertEqual(cpd.busiest_window(tie, DAY0, 600), DAY0 + 600)  # earliest of equals


class TestDayParity(unittest.TestCase):
    """Whole-day oracle (time sweep, no spatial grid) vs the contacts in run_day's segments."""

    def dense_at(self, t0, n=500, seed=11, span=900):
        rng = random.Random(seed)
        return [Fix(f"36700{rng.randrange(60):04d}", float(t0 + rng.randrange(span)),
                    40.5 + rng.uniform(0, 0.01), -74.0 + rng.uniform(0, 0.013),
                    rng.choice([None, 0.1, 0.5, 3.0]), f"d{seed}-{i}")
                for i in range(n)]

    def day(self):
        # Dense traffic straddling the 01:00 and 02:00 window boundaries, plus TestRunDay's pairs.
        return (TestRunDay().fixes() + self.dense_at(DAY0 + 3600 - 450) +
                self.dense_at(DAY0 + 7200 - 450, seed=12))

    def test_time_sweep_equals_all_pairs_including_the_tolerance_edge(self):
        fx = self.dense_at(DAY0 + 3600, n=600)
        tol = int(P.time_tolerance_s)
        edge = [Fix("367100001", float(DAY0 + 5000), 40.6, -74.0, 0.1, "e0"),
                Fix("367100002", float(DAY0 + 5000 + tol), 40.6, -74.0, 0.1, "e1"),      # in
                Fix("367100003", float(DAY0 + 5000 + tol + 1), 40.6, -74.0, 0.1, "e2"),  # out of e0
                Fix("367100004", float(DAY0 + 5000), 40.6, -74.0, 0.1, "e3")]            # same t
        fx += edge
        got, checks = cpd._sweep(fx, P)
        self.assertEqual(got, cpd._brute(fx, P))
        self.assertIn(frozenset(("e0", "e1")), got)
        self.assertNotIn(frozenset(("e0", "e2")), got)
        self.assertIn(frozenset(("e0", "e3")), got)
        self.assertGreater(len(got), 100)
        self.assertGreater(checks, len(got))

    def test_whole_day_parity_holds_across_window_boundaries(self):
        fx = self.day()
        times = {f.row_id: f.t for f in fx}
        oracle, _ = cpd._sweep(fx, P)
        straddle = [pr for pr in oracle
                    if len({int((times[r] - DAY0) // 3600) for r in pr}) == 2]
        self.assertGreater(len(straddle), 10)  # contacts that only the window carry can find
        for w in (3600, 600, 86400):
            with self.subTest(window_s=w):
                r = cpd.day_parity(cpd.run_day(fx, P, DAY0, window_s=w), fx, P)
                self.assertTrue(r["equal"], r)
                self.assertEqual((r["missing"], r["extra"], r["duplicates"]), (0, 0, 0))
                self.assertEqual(r["oracle_contacts"], len(oracle))
                self.assertEqual(r["segment_contacts"], len(oracle))
                self.assertEqual(r["profile_contacts"], len(oracle))
                self.assertEqual(r["n_fixes"], len(fx))
                self.assertEqual(r["scope"], "whole_day")

    def test_reports_dropped_duplicated_and_invented_contacts(self):
        from dataclasses import replace
        fx = self.day()
        run = cpd.run_day(fx, P, DAY0, window_s=3600)
        i = next(k for k, s in enumerate(run["segments"]) if len(s.contact_rows) > 1)
        s = run["segments"][i]
        cases = {
            "missing": replace(s, contact_rows=s.contact_rows[1:]),
            "duplicates": replace(s, contact_rows=s.contact_rows + s.contact_rows[:1]),
            "extra": replace(s, contact_rows=s.contact_rows + (("nobody-a", "nobody-b"),)),
        }
        for field, bad in cases.items():
            with self.subTest(field=field):
                segs = run["segments"][:i] + [bad] + run["segments"][i + 1:]
                r = cpd.day_parity(dict(run, segments=segs), fx, P)
                self.assertFalse(r["equal"])
                self.assertEqual(r[field], 1)

    def test_profile_contact_count_must_agree_with_the_segments(self):
        fx = self.day()
        run = cpd.run_day(fx, P, DAY0, window_s=3600)
        profiles = [dict(pr) for pr in run["profiles"]]
        profiles[0]["exact_contacts"] += 1
        r = cpd.day_parity(dict(run, profiles=profiles), fx, P)
        self.assertFalse(r["equal"])
        self.assertEqual((r["missing"], r["extra"], r["duplicates"]), (0, 0, 0))

    def test_a_faulty_shared_screen_fails_both_parity_checks(self):
        # #66 review: a screen that silently drops one valid vessel must not pass parity.
        fx = side_by_side(DAY0 + 3600, DAY0 + 3 * 3600)
        control = cpd.run_day(fx, P, DAY0, window_s=3600)
        self.assertTrue(control["segments"])
        self.assertTrue(cpd.day_parity(control, fx, P)["equal"])
        self.assertTrue(cpd.parity_window(fx, P, DAY0 + 3600, DAY0 + 4200, max_fixes=1000)["equal"])
        real = cp.screen_fixes

        def drops_one_vessel(fixes, p):
            eligible, audit = real(fixes, p)
            return [f for f in eligible if f.mmsi != "367000002"], audit
        cp.screen_fixes = drops_one_vessel
        try:
            run = cpd.run_day(fx, P, DAY0, window_s=3600)
            day = cpd.day_parity(run, fx, P)
            window = cpd.parity_window(fx, P, DAY0 + 3600, DAY0 + 4200, max_fixes=1000)
        finally:
            cp.screen_fixes = real
        self.assertEqual(run["segments"], [])
        self.assertFalse(day["equal"])
        self.assertEqual(day["missing"], day["oracle_contacts"])
        self.assertGreater(day["missing"], 0)
        self.assertFalse(window["equal"])

    def test_oracle_eligibility_matches_the_screen_on_every_kind_of_value(self):
        nan, inf = float("nan"), float("inf")
        cases = [(0.0, 40.5, -74.0, s) for s in (None, nan, inf, -inf, -0.1, 0.0, 1.0, 1.0001, 5.0)]
        cases += [(nan, 40.5, -74.0, 0.1), (inf, 40.5, -74.0, 0.1), (0.0, nan, -74.0, 0.1),
                  (0.0, 91.0, -74.0, 0.1), (0.0, 40.5, -181.0, 0.1), (0.0, 90.0, 180.0, 0.1)]
        fx = [Fix(f"36700{i:04d}", DAY0 + t if t == t and abs(t) != inf else t, la, lo, sg, f"v{i}")
              for i, (t, la, lo, sg) in enumerate(cases)]
        want = {f.row_id for f in cp.screen_fixes(fx, P)[0]}
        self.assertEqual({f.row_id for f in cpd._oracle_eligible(fx, P)}, want)
        self.assertTrue(0 < len(want) < len(fx))

    def test_repeated_row_keys_fail_closed_before_any_comparison(self):
        # Two real contacts reusing one pair of row keys would collapse to one in a set.
        t = DAY0 + 3600
        fx = [Fix("367000001", float(t), 40.5, -74.0, 0.2, "A"),
              Fix("367000002", float(t), 40.5005, -74.0, 0.2, "B"),
              Fix("367000001", float(t + 600), 40.6, -74.0, 0.2, "A"),
              Fix("367000002", float(t + 600), 40.6005, -74.0, 0.2, "B")]
        run = cpd.run_day(fx, P, DAY0, window_s=3600)
        with self.assertRaisesRegex(ValueError, "row keys are not unique"):
            cpd.day_parity(run, fx, P)
        with self.assertRaisesRegex(ValueError, "row keys are not unique"):
            cpd.parity_window(fx, P, t, t + 900, max_fixes=1000)
        unique = [f._replace(row_id=f"{f.row_id}{i}") for i, f in enumerate(fx)]
        r = cpd.day_parity(cpd.run_day(unique, P, DAY0, window_s=3600), unique, P)
        self.assertTrue(r["equal"])
        self.assertEqual(r["oracle_contacts"], 2)

    def test_oracle_ignores_known_fast_and_counts_unknown_speed(self):
        fx = side_by_side(DAY0 + 3600, DAY0 + 3600 + 600)
        fast = [f._replace(sog=5.0) if f.mmsi == "367000001" else f for f in fx]
        unknown = [f._replace(sog=None) if f.mmsi == "367000001" else f for f in fx]
        self.assertEqual(cpd._sweep(fast, P)[0], set())
        self.assertEqual(len(cpd._sweep(unknown, P)[0]), len(cpd._sweep(fx, P)[0]))


class TestSummary(unittest.TestCase):
    def test_counts_reconcile_and_carry_no_identifiers(self):
        fx = (side_by_side(DAY0 + 3600, DAY0 + 4 * 3600) +
              side_by_side(DAY0 + 5 * 3600, DAY0 + 8 * 3600, lat=41.5, a="367000003", b="367000004"))
        fx = [f._replace(sog=None) if f.mmsi == "367000004" else f for f in fx]
        run = cpd.run_day(fx, P, DAY0, window_s=3600)
        s = cpd.summarize(run, fx, cpd.core_box(REGION))
        self.assertEqual(sum(s["segments_by_status"].values()), len(run["segments"]))
        self.assertEqual(s["segments_by_status"]["candidate"], 1)
        self.assertEqual(s["segments_by_status"]["unknown"], 1)
        self.assertEqual(s["unknown_reasons"], {"sog_missing": 1})
        self.assertEqual(s["segments_touching_core"], 1)  # the 41.5N pair is outside NY Bight
        text = json.dumps(s)
        for f in fx:
            self.assertNotIn(f.mmsi, text)
            self.assertNotIn(str(f.row_id), text)

    def test_a_pair_touches_the_core_when_either_vessel_is_inside(self):
        # Lower MMSI (row_a) just north of the core, higher MMSI (row_b) just inside it.
        north = REGION.north
        fx = (track("367000001", north + 0.0006, -73.8, DAY0 + 3600, DAY0 + 4 * 3600, 60, "a-") +
              track("367000002", north - 0.0006, -73.8, DAY0 + 3600, DAY0 + 4 * 3600, 60, "b-"))
        run = cpd.run_day(fx, P, DAY0, window_s=3600)
        self.assertEqual(cpd.summarize(run, fx, cpd.core_box(REGION))["segments_touching_core"], 1)

    def test_segment_records_hold_identifiers_for_the_private_file_only(self):
        run = cpd.run_day(side_by_side(DAY0 + 3600, DAY0 + 4 * 3600), P, DAY0, window_s=3600)
        recs = [cpd.segment_record(s) for s in run["segments"]]
        self.assertEqual({r["status"] for r in recs}, {"candidate"})
        self.assertEqual(recs[0]["participants"], ["367000001", "367000002"])
        self.assertEqual(recs[0]["port_context"], "unknown")
        self.assertTrue(recs[0]["window_start"].endswith("Z"))
        json.dumps(recs)


class CommittedYarnRunTests(unittest.TestCase):
    """The committed one-day YARN receipt: paired with its saved status, bound to the GS-05
    positions day, internally consistent, current with config, and identifier-free."""

    RUN, STATUS = ROOT / "docs/gs07_silver_day_yarn_run.json", ROOT / "docs/gs07_silver_day_yarn_status.txt"

    @classmethod
    def setUpClass(cls):
        cls.r = json.loads(cls.RUN.read_text())
        cls.status = cls.STATUS.read_text()
        cls.gs05 = json.loads((ROOT / "docs/gs05_silver_day_yarn_run.json").read_text())

    def test_receipt_is_a_succeeded_yarn_application(self):
        r = self.r
        # Byte-identical cluster output from code 7284855, whose driver wrote this status string;
        # later drivers write "gs07_silver_day_ok_pair_with_yarn_status". Either way the receipt
        # does not self-certify: the saved status below is what shows SUCCEEDED.
        self.assertEqual((r["status"], r["code_sha"], r["master"], r["spark_version"]),
                         ("gs07_silver_day_ok_pending_yarn_status", "7284855", "yarn", "3.5.3"))
        self.assertRegex(r["application_id"], r"^application_\d+_\d+$")
        self.assertIn(f"Application-Id : {r['application_id']}\n", self.status)
        self.assertIn("Application-Name : gs07-silver-day\n", self.status)
        self.assertIn("State : FINISHED\n", self.status)
        self.assertIn("Final-State : SUCCEEDED\n", self.status)

    def test_input_is_the_gs05_positions_day(self):
        sel = self.r["selection"]
        self.assertEqual(self.r["source_date"], "2024-01-02")
        self.assertEqual(sel["input_rows"], self.gs05["counts"]["positions"])
        self.assertEqual(sel["source_snapshot"], self.gs05["source_snapshot"])

    def test_parity_and_counts_are_consistent(self):
        r, sel, s = self.r, self.r["selection"], self.r["summary"]
        par = r["parity"]
        self.assertTrue(par["equal"])
        self.assertEqual((par["missing"], par["extra"]), (0, 0))
        self.assertEqual(par["bucketed_contacts"], par["brute_force_contacts"])
        self.assertLessEqual(par["n_fixes"], r["thresholds"]["encounter_parity_max_fixes"])
        self.assertEqual(sel["in_box"] - sel["selected"], sel["sog_ineligible"])
        self.assertEqual(sel["selected"], s["fixes"])
        self.assertLessEqual(sel["selected"], r["thresholds"]["encounter_silver_max_rows"])
        self.assertEqual(sum(s["segments_by_status"].values()), s["segments"])
        self.assertEqual(sum(s["segments_by_evidence"].values()), s["segments"])
        self.assertEqual(r["events"]["count"], s["segments"])
        self.assertEqual(s["windows"], 24)
        self.assertEqual(s["port_context"], "unknown")
        self.assertEqual(r["region"]["core"], cpd.core_box(REGION))
        self.assertEqual(r["region"]["selection_box"], cpd.selection_box(REGION, P))

    def test_thresholds_match_current_config(self):
        from ghost_ships.detectors import coverage_gaps as cg
        cfg = q1.load_thresholds(ROOT / "configs/config.yaml")
        used = self.r["thresholds"]
        self.assertEqual(self.r["config_hash"], cg.config_hash(used))
        for k, v in used.items():
            if k in cfg:  # without PyYAML the fallback loader reads numeric keys only
                self.assertEqual(cfg[k], v, k)

    def test_committed_files_carry_no_vessel_identifiers(self):
        text = self.RUN.read_text()
        self.assertTrue(self.r["events"]["contains_vessel_identifiers"])  # describes the private file
        for key in ("participants", "contact_rows", "mmsi", "mmsi_a", "mmsi_b"):
            self.assertNotIn(f'"{key}"', text)
        self.assertEqual(re.findall(r"(?<![0-9a-f])\d{9}(?![0-9a-f])", text + self.status), [])


class CommittedWholeDayParityRunTests(CommittedYarnRunTests):
    """The second YARN receipt for the same day: whole-day parity, plus everything above."""

    RUN = ROOT / "docs/gs07_silver_day_parity_yarn_run.json"
    STATUS = ROOT / "docs/gs07_silver_day_parity_yarn_status.txt"

    def test_receipt_is_a_succeeded_yarn_application(self):
        r = self.r
        self.assertEqual((r["status"], r["code_sha"], r["master"], r["spark_version"]),
                         ("gs07_silver_day_ok_pair_with_yarn_status", "f52bdd9", "yarn", "3.5.3"))
        self.assertRegex(r["application_id"], r"^application_\d+_\d+$")
        self.assertIn(f"Application-Id : {r['application_id']}\n", self.status)
        self.assertIn("Application-Name : gs07-silver-day\n", self.status)
        self.assertIn("State : FINISHED\n", self.status)
        self.assertIn("Final-State : SUCCEEDED\n", self.status)

    def test_whole_day_parity_is_exact_over_every_selected_fix(self):
        r, dp = self.r, self.r["day_parity"]
        self.assertTrue(dp["equal"])
        self.assertEqual(dp["scope"], "whole_day")
        self.assertEqual((dp["missing"], dp["extra"], dp["duplicates"]), (0, 0, 0))
        self.assertEqual(dp["n_fixes"], r["selection"]["selected"])
        self.assertEqual(dp["n_fixes"], r["summary"]["fixes"])
        contacts = {dp["oracle_contacts"], dp["segment_contacts"], dp["profile_contacts"],
                    r["summary"]["exact_contacts"]}
        self.assertEqual(len(contacts), 1, dp)
        self.assertGreaterEqual(dp["pair_checks"], dp["oracle_contacts"])
        self.assertIn("day_parity", r["seconds"])

    def test_reproduces_the_first_run_of_the_day(self):
        first = json.loads(CommittedYarnRunTests.RUN.read_text())
        self.assertNotEqual(self.r["application_id"], first["application_id"])
        for key in ("input_positions", "source_date", "region", "thresholds", "config_hash",
                    "window_minutes", "selection", "summary", "parity", "events"):
            self.assertEqual(self.r[key], first[key], key)
        self.assertNotIn("day_parity", first)  # the first run predates the whole-day check


if __name__ == "__main__":
    unittest.main()
