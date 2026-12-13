"""GS-08 identity/position evidence checks (T3).

Duplicates, same-time conflicts and positive-elapsed-time speed must stay on separate
paths; clock noise must not become a speed outlier; persistence is required before a
multi-track (clone) candidate; provider-modified static identity limits are reported.
"""
import random
import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.ingest.validation import HEADER  # noqa: E402 - local src path above
from ghost_ships.lake.bronze import adapt_row  # noqa: E402
from ghost_ships.lake.views import project_evidence  # noqa: E402

DAY = "2024-01-02"
SHA = "a" * 64
SNAPSHOT = "b" * 64
FILE = f"ais-{DAY}.csv.zst"
MMSI = "368219290"
NY = (-73.8, 40.5)  # (lon, lat)
FAR = (-70.9, 42.3)  # roughly 310 km from NY


def spec(time, lonlat, mmsi=MMSI, **extra):
    lon, lat = lonlat
    return {"mmsi": mmsi, "base_date_time": f"{DAY} {time}",
            "longitude": repr(lon), "latitude": repr(lat), **extra}


def project(*specs):
    records = []
    for ordinal, s in enumerate(specs, 1):
        raw = {k: "" for k in HEADER}
        raw.update(sog="0.0", transceiver="A")
        raw.update(s)
        records.append(adapt_row([raw[k] for k in HEADER], source_date=DAY,
                                 source_sha256=SHA, ordinal=ordinal))
    return project_evidence(records, source_date=DAY, source_sha256=SHA, source_file=FILE,
                            source_snapshot=SNAPSHOT, max_records=max(1, len(records)))


def positions(*specs):
    return project(*specs)["positions"]


def params(**overrides):
    from ghost_ships.detectors.identity_evidence import IdentityParams
    base = dict(review_max_knots=50.0, clock_tolerance_s=1.0, clone_window_s=600.0,
                clone_min_sep_m=50_000.0, clone_min_track_fixes=3, clone_min_alternations=2,
                episode_max_gap_s=600.0)
    base.update(overrides)
    return IdentityParams(**base)


def check(rows, **overrides):
    from ghost_ships.detectors.identity_evidence import check_identity_evidence
    return check_identity_evidence(rows, params(**overrides), max_records=10_000)


class TestSeparatePaths(unittest.TestCase):
    def test_exact_duplicates_take_the_duplicate_path_only(self):
        out = check(positions(spec("00:00:00", NY), spec("00:00:00", NY)))
        self.assertEqual(len(out["duplicates"]), 1)
        dup = out["duplicates"][0]
        self.assertEqual(dup["n_rows"], 2)
        self.assertEqual(len(set(dup["source_row_keys"])), 2)  # physical rows kept
        self.assertEqual(dup["exact_raw_multiplicities"], [2, 2])
        self.assertEqual(out["conflicts"], [])
        self.assertEqual(out["speed_edges"], [])
        self.assertEqual(out["counts"]["positive_dt_pairs_evaluated"], 0)

    def test_same_point_with_different_fields_is_a_duplicate_position_not_a_conflict(self):
        out = check(positions(spec("00:00:00", NY, sog="1.0"), spec("00:00:00", NY, sog="2.0")))
        self.assertEqual(len(out["duplicates"]), 1)
        self.assertEqual(out["duplicates"][0]["exact_raw_multiplicities"], [1, 1])
        self.assertEqual(out["conflicts"], [])

    def test_duplicates_inside_a_conflict_keep_their_own_path_and_multiplicity(self):
        # Review PR #39: NY twice (exact raw duplicate) and FAR once, all in one second.
        out = check(positions(spec("00:00:00", NY), spec("00:00:00", NY),
                              spec("00:00:00", FAR)))
        [dup] = out["duplicates"]
        self.assertEqual(dup["n_rows"], 2)
        self.assertEqual(dup["exact_raw_multiplicities"], [2, 2])
        self.assertTrue(dup["in_conflict_group"])
        self.assertEqual(dup["position"], list(NY))
        [conflict] = out["conflicts"]
        self.assertEqual(conflict["n_rows"], 3)
        by_point = {tuple(p["position"]): p for p in conflict["positions"]}
        self.assertEqual(by_point[NY]["n_rows"], 2)
        self.assertEqual(by_point[NY]["exact_raw_multiplicities"], [2, 2])
        self.assertEqual(by_point[FAR]["exact_raw_multiplicities"], [1])
        self.assertEqual(sorted(k for p in conflict["positions"] for k in p["source_row_keys"]),
                         sorted(conflict["source_row_keys"]))
        self.assertEqual(out["counts"]["duplicate_groups"], 1)
        self.assertEqual(out["counts"]["duplicate_groups_in_conflict"], 1)

    def test_plain_duplicates_are_not_marked_as_in_conflict(self):
        out = check(positions(spec("00:00:00", NY), spec("00:00:00", NY)))
        self.assertFalse(out["duplicates"][0]["in_conflict_group"])
        self.assertEqual(out["counts"]["duplicate_groups_in_conflict"], 0)

    def test_same_time_separation_is_conflict_evidence_never_a_speed(self):
        out = check(positions(spec("00:00:00", NY), spec("00:00:00", FAR),
                              spec("00:10:00", NY)))
        self.assertEqual(len(out["conflicts"]), 1)
        conflict = out["conflicts"][0]
        self.assertEqual(conflict["n_distinct_positions"], 2)
        self.assertGreater(conflict["max_separation_m"], 300_000)
        self.assertNotIn("implied_knots", conflict)
        self.assertEqual(out["duplicates"], [])
        for edge in out["speed_edges"]:
            self.assertGreater(edge["dt_s"], 0)
            self.assertNotEqual(edge["time_from"], edge["time_to"])

    def test_positive_dt_jump_is_a_speed_edge_with_nominal_and_clock_bounded_speed(self):
        out = check(positions(spec("00:00:00", NY), spec("00:01:00", (NY[0], NY[1] + 0.09))))
        self.assertEqual(out["conflicts"], [])
        self.assertEqual(out["duplicates"], [])
        [edge] = out["speed_edges"]
        self.assertEqual(edge["status"], "exceeds_review_threshold")
        self.assertEqual(edge["dt_s"], 60.0)
        self.assertGreater(edge["implied_knots_nominal"], edge["implied_knots_lower_bound"])
        self.assertGreater(edge["implied_knots_lower_bound"], 50.0)
        self.assertFalse(edge["endpoint_conflict"])

    def test_plausible_fast_vessel_is_not_flagged(self):
        out = check(positions(spec("00:00:00", NY), spec("00:01:00", (NY[0], NY[1] + 0.00833))))
        self.assertEqual(out["speed_edges"], [])
        self.assertEqual(out["counts"]["positive_dt_pairs_evaluated"], 1)
        self.assertEqual(out["multi_track"], [])

    def test_vessels_never_mix(self):
        out = check(positions(spec("00:00:00", NY), spec("00:00:00", FAR, mmsi="366999999")))
        self.assertEqual(out["conflicts"], [])
        self.assertEqual(out["speed_edges"], [])

    def test_gs05_conflict_flag_disagreement_fails_closed(self):
        rows = positions(spec("00:00:00", NY), spec("00:00:00", FAR))
        rows[0] = {**rows[0], "same_time_conflict": False}
        with self.assertRaisesRegex(ValueError, "same_time_conflict"):
            check(rows)

    def test_row_outside_the_silver_contract_fails_closed(self):
        rows = positions(spec("00:00:00", NY))
        with self.assertRaisesRegex(ValueError, "mmsi"):
            check([{**rows[0], "mmsi": 368219290}])
        with self.assertRaisesRegex(ValueError, "missing"):
            check([{k: v for k, v in rows[0].items() if k != "same_time_conflict"}])

    def test_bound_is_enforced_without_partial_output(self):
        from ghost_ships.detectors.identity_evidence import check_identity_evidence
        rows = positions(spec("00:00:00", NY), spec("00:01:00", NY))
        with self.assertRaisesRegex(ValueError, "max_records"):
            check_identity_evidence(rows, params(), max_records=1)


class TestProvenance(unittest.TestCase):
    """Review PR #39: shape checks must fail closed; they are not authenticity checks."""

    def test_impossible_source_day_is_rejected_even_with_a_matching_file_name(self):
        row = positions(spec("00:00:00", NY))[0]
        for day in ("2024-99-99", "2023-02-29", "2024-1-01"):
            with self.subTest(day=day), self.assertRaisesRegex(ValueError, "source_date"):
                check([{**row, "source_date": day, "source_file": f"ais-{day}.csv.zst"}])

    def test_rows_from_different_snapshots_are_never_merged(self):
        rows = positions(spec("00:00:00", NY), spec("00:00:00", FAR))
        rows[1] = {**rows[1], "source_snapshot": "c" * 64}
        with self.assertRaisesRegex(ValueError, "source_snapshot"):
            check(rows)

    def test_mixed_snapshots_are_rejected_even_without_a_conflict(self):
        rows = positions(spec("00:00:00", NY), spec("00:01:00", NY, mmsi="366999999"))
        rows[1] = {**rows[1], "source_snapshot": "c" * 64}
        with self.assertRaisesRegex(ValueError, "source_snapshot"):
            check(rows)

    def test_one_source_day_cannot_have_two_archive_digests(self):
        rows = positions(spec("00:00:00", NY), spec("00:01:00", NY))
        rows[1] = {**rows[1], "source_sha256": "d" * 64}
        with self.assertRaisesRegex(ValueError, "source_sha256"):
            check(rows)

    def test_badly_shaped_keys_are_rejected(self):
        row = positions(spec("00:00:00", NY))[0]
        for key, bad in (("source_row_key", "A" * 64), ("source_snapshot", "b" * 63),
                         ("source_sha256", 64)):
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, key):
                check([{**row, key: bad}])


class TestClockNoise(unittest.TestCase):
    def test_one_second_jitter_is_clock_sensitive_not_an_outlier(self):
        # 40 m in 1 s is ~78 kn nominal, but only ~26 kn if each stamp may be off by 1 s.
        out = check(positions(spec("00:00:00", NY), spec("00:00:01", (NY[0], NY[1] + 0.00036))))
        [edge] = out["speed_edges"]
        self.assertEqual(edge["status"], "clock_sensitive")
        self.assertGreater(edge["implied_knots_nominal"], 50.0)
        self.assertLessEqual(edge["implied_knots_lower_bound"], 50.0)
        self.assertEqual(out["counts"]["edges_exceeding_review_threshold"], 0)
        self.assertEqual(out["multi_track"], [])

    def test_zero_tolerance_makes_the_same_jitter_an_outlier(self):
        out = check(positions(spec("00:00:00", NY), spec("00:00:01", (NY[0], NY[1] + 0.00036))),
                    clock_tolerance_s=0.0)
        self.assertEqual(out["speed_edges"][0]["status"], "exceeds_review_threshold")

    def test_tiny_same_second_disagreement_stays_a_conflict_on_one_track(self):
        out = check(positions(spec("00:00:00", NY), spec("00:00:00", (NY[0], NY[1] + 0.00027)),
                              spec("00:01:00", NY)))
        self.assertEqual(len(out["conflicts"]), 1)
        self.assertLess(out["conflicts"][0]["max_separation_m"], 50)
        self.assertEqual(out["multi_track"], [])

    def test_jittered_alternating_stamps_on_one_track_do_not_create_clones(self):
        # Reports stamped out of order by a second still form one plausible track.
        rows = positions(*(spec(f"00:00:{s:02d}", (NY[0], NY[1] + 0.00005 * k))
                           for k, s in enumerate([0, 2, 1, 3, 5, 4, 6])))
        out = check(rows)
        self.assertEqual(out["counts"]["edges_exceeding_review_threshold"], 0)
        self.assertEqual(out["multi_track"], [])


class TestPersistence(unittest.TestCase):
    def test_single_bad_fix_is_an_isolated_jump_not_a_clone(self):
        out = check(positions(spec("00:00:00", NY), spec("00:01:00", NY), spec("00:02:00", FAR),
                              spec("00:03:00", NY), spec("00:04:00", NY)))
        [jump] = out["isolated_jumps"]
        self.assertEqual(jump["time"], f"{DAY}T00:02:00Z")
        self.assertEqual(len(out["multi_track"]), 1)
        record = out["multi_track"][0]
        self.assertEqual(record["status"], "transient_multi_track")
        self.assertEqual(record["reasons"], ["track_below_min_fixes", "persistence_below_min",
                                             "no_near_simultaneous_separation"])

    def test_persistent_alternating_tracks_are_a_candidate(self):
        rows = positions(*(spec(f"00:{2 * i:02d}:00", NY if i % 2 == 0 else FAR)
                           for i in range(8)))
        out = check(rows)
        [record] = out["multi_track"]
        self.assertEqual(record["status"], "persistent_multi_track_candidate")
        self.assertEqual(record["reasons"], [])
        self.assertEqual(sorted(t["n_fixes"] for t in record["tracks"]), [4, 4])
        self.assertEqual(record["track_switches"], 7)
        self.assertEqual(record["co_present_timestamps"], 0)
        self.assertGreater(record["near_simultaneous_separated_pairs"], 0)
        self.assertGreater(record["max_near_simultaneous_separation_m"], 300_000)
        self.assertEqual(out["isolated_jumps"], [])

    def test_alternation_with_too_little_separation_stays_transient(self):
        # 40 km apart every 2 min is far too fast for one track, but below the 50 km
        # clone separation, so no near-simultaneous separated pair exists.
        near = (NY[0], NY[1] + 0.36)
        rows = positions(*(spec(f"00:{2 * i:02d}:00", NY if i % 2 == 0 else near)
                           for i in range(6)))
        [record] = check(rows)["multi_track"]
        self.assertEqual(record["status"], "transient_multi_track")
        self.assertEqual(record["reasons"], ["no_near_simultaneous_separation"])

    def test_alternation_slower_than_the_episode_gap_is_never_persistent(self):
        # 30 min between reports: every report is its own episode, so nothing persists.
        times = ["00:00:00", "00:30:00", "01:00:00", "01:30:00", "02:00:00", "02:30:00"]
        out = check(positions(*(spec(t, NY if i % 2 == 0 else FAR)
                                for i, t in enumerate(times))))
        self.assertEqual(out["multi_track"], [])
        self.assertEqual(out["counts"]["persistent_candidates"], 0)

    def test_return_after_an_unsupported_gap_adds_no_persistence(self):
        # Review PR #39 (341817c): one NY fix 23 h later turned this transient episode
        # into a "persistent" candidate. Persistence must stay inside one episode.
        base = [spec("00:00:00", NY), spec("00:01:00", NY), spec("00:02:00", NY),
                spec("00:03:00", FAR), spec("00:04:00", FAR), spec("00:05:00", FAR)]
        before = check(positions(*base))
        [record] = before["multi_track"]
        self.assertEqual(record["status"], "transient_multi_track")
        self.assertEqual(record["track_switches"], 1)
        after = check(positions(*base, spec("23:00:00", NY)))
        self.assertEqual(after["counts"]["persistent_candidates"], 0)
        [record] = after["multi_track"]
        self.assertEqual(record["status"], "transient_multi_track")
        self.assertEqual(record["track_switches"], 1)
        self.assertEqual((record["episode_start"], record["episode_end"]),
                         (f"{DAY}T00:00:00Z", f"{DAY}T00:05:00Z"))
        self.assertEqual(after["counts"]["episodes"], 2)

    def test_pattern_split_into_single_track_episodes_is_reported_as_censored(self):
        # NY, 38 min silence, FAR, 38 min silence, NY. Each episode has one track, so no
        # episode-level multi-track record exists; the split is reported as censored
        # (never a candidate) instead of disappearing.
        specs = ([spec(t, NY) for t in ("00:00:00", "00:01:00", "00:02:00")] +
                 [spec(t, FAR) for t in ("00:40:00", "00:41:00", "00:42:00")] +
                 [spec(t, NY) for t in ("01:20:00", "01:21:00", "01:22:00")])
        out = check(positions(*specs))
        self.assertEqual(out["counts"]["episodes"], 3)
        self.assertEqual(out["multi_track"], [])
        jumps = [(e["time_from"], e["time_to"]) for e in out["speed_edges"]
                 if e["status"] == "exceeds_review_threshold"]
        self.assertEqual(jumps, [(f"{DAY}T00:02:00Z", f"{DAY}T00:40:00Z"),
                                 (f"{DAY}T00:42:00Z", f"{DAY}T01:20:00Z")])
        [split] = out["split_patterns"]
        self.assertEqual(split["status"], "censored_by_episode_gap")
        self.assertEqual(split["episodes_spanned"], 3)
        self.assertEqual(split["cross_gap_jumps"], 2)
        self.assertEqual(sorted(t["n_fixes"] for t in split["tracks"]), [3, 6])
        self.assertEqual(sorted(t["n_episodes"] for t in split["tracks"]), [1, 2])
        self.assertEqual(out["counts"]["split_patterns"], 1)
        self.assertEqual(out["counts"]["persistent_candidates"], 0)

    def test_split_record_is_never_a_candidate_even_for_long_alternation(self):
        times = ["00:00:00", "00:30:00", "01:00:00", "01:30:00", "02:00:00", "02:30:00"]
        out = check(positions(*(spec(t, NY if i % 2 == 0 else FAR)
                                for i, t in enumerate(times))))
        [split] = out["split_patterns"]
        self.assertEqual(split["status"], "censored_by_episode_gap")
        self.assertEqual(split["cross_gap_jumps"], 5)
        self.assertEqual(out["counts"]["persistent_candidates"], 0)
        self.assertNotIn("persistent", split["status"])

    def test_the_reviewed_23_hour_return_is_not_misreported_as_split(self):
        # NY/FAR alternate 3+3 inside episode 0 -- a full pattern on its own -- then one
        # more, otherwise-compatible NY fix returns 23 h later. The whole-run track
        # assignment (which ignores gaps) attaches that return fix to the NY track,
        # so the union of substantial tracks spans both episodes; but the episode-0
        # fixes alone already give both tracks their clone_min_track_fixes, so nothing
        # about the real pattern was actually split by the gap. No split record should
        # claim it was.
        base = [spec("00:00:00", NY), spec("00:01:00", NY), spec("00:02:00", NY),
                spec("00:03:00", FAR), spec("00:04:00", FAR), spec("00:05:00", FAR),
                spec("23:00:00", NY)]
        out = check(positions(*base))
        self.assertEqual(out["multi_track"][0]["status"], "transient_multi_track")
        self.assertEqual(out["split_patterns"], [])
        self.assertEqual(out["counts"]["split_patterns"], 0)

    def test_a_genuine_persistent_candidate_is_not_misreported_as_split_either(self):
        # Six alternating fixes inside episode 0 reach clone_min_alternations (2) and
        # form a persistent_multi_track_candidate entirely within that one episode.
        # One more compatible NY fix 23 h later must not turn that settled candidate
        # into a spurious "censored_by_episode_gap" split record.
        times = ["00:00:00", "00:01:00", "00:02:00", "00:03:00", "00:04:00", "00:05:00"]
        base = [spec(t, NY if i % 2 == 0 else FAR) for i, t in enumerate(times)]
        out = check(positions(*base, spec("23:00:00", NY)))
        self.assertEqual(out["multi_track"][0]["status"], "persistent_multi_track_candidate")
        self.assertEqual(out["split_patterns"], [])

    def test_split_record_carries_source_day_provenance(self):
        specs = ([spec(t, NY) for t in ("00:00:00", "00:01:00", "00:02:00")] +
                 [spec(t, FAR) for t in ("00:40:00", "00:41:00", "00:42:00")] +
                 [spec(t, NY) for t in ("01:20:00", "01:21:00", "01:22:00")])
        out = check(positions(*specs))
        [split] = out["split_patterns"]
        self.assertEqual(split["source_days"], [{"source_date": DAY, "source_sha256": SHA}])

    def test_a_complete_earlier_episode_does_not_suppress_a_later_split(self):
        # Review of #46 at 1e6f605: an episode with a complete persistent pattern used to
        # suppress every split record for the MMSI, including an unrelated later pattern
        # that gaps genuinely split. Suppression must be scoped to the complete pattern.
        C, D = (-80.0, 30.0), (-77.0, 32.0)
        later = ([spec(t, C) for t in ("03:00:00", "03:01:00", "03:02:00")] +
                 [spec(t, D) for t in ("03:40:00", "03:41:00", "03:42:00")])
        complete = [spec(f"00:{2 * i:02d}:00", NY if i % 2 == 0 else FAR) for i in range(8)]
        alone = check(positions(*later))
        both = check(positions(*complete, *later))
        self.assertEqual(both["multi_track"][0]["status"], "persistent_multi_track_candidate")
        [split_alone] = alone["split_patterns"]
        [split_both] = both["split_patterns"]

        def shape(rec):
            return sorted((t["n_fixes"], t["start"], t["end"], t["n_episodes"])
                          for t in rec["tracks"])
        self.assertEqual(shape(split_both), shape(split_alone))
        self.assertEqual(shape(split_both), [(3, f"{DAY}T03:00:00Z", f"{DAY}T03:02:00Z", 1),
                                             (3, f"{DAY}T03:40:00Z", f"{DAY}T03:42:00Z", 1)])
        self.assertEqual(split_both["episodes_spanned"], 2)
        self.assertEqual(split_both["cross_gap_jumps"], split_alone["cross_gap_jumps"])
        # the complete NY/FAR pattern is not folded into the split record
        keys_complete = {k for r in positions(*complete) for k in [r["source_row_key"]]}
        self.assertFalse(keys_complete & {k for t in split_both["tracks"]
                                          for k in t["source_row_keys"]})

    def test_split_record_binds_its_source_snapshot(self):
        # Review of #46 at 1e6f605: changing only the snapshot left the record unchanged.
        specs = ([spec(t, NY) for t in ("00:00:00", "00:01:00", "00:02:00")] +
                 [spec(t, FAR) for t in ("00:40:00", "00:41:00", "00:42:00")])
        rows = positions(*specs)
        [a] = check(rows)["split_patterns"]
        self.assertEqual(a["source_snapshot"], rows[0]["source_snapshot"])
        [b] = check([{**r, "source_snapshot": "c" * 64} for r in rows])["split_patterns"]
        self.assertEqual(b["source_snapshot"], "c" * 64)
        self.assertNotEqual(a, b)

    def test_no_split_record_without_two_substantial_tracks_across_episodes(self):
        cases = {
            "one track across a gap": [spec(t, NY) for t in
                                       ("00:00:00", "00:01:00", "00:02:00", "01:00:00",
                                        "01:01:00")],
            "one bad fix after a gap": [spec(t, NY) for t in
                                        ("00:00:00", "00:01:00", "00:02:00")] +
                                       [spec("01:00:00", FAR)],
            "both tracks inside one episode": [spec(f"00:{2 * i:02d}:00",
                                                    NY if i % 2 == 0 else FAR)
                                               for i in range(8)],
            "single episode": [spec("00:00:00", NY)],
        }
        for name, specs in cases.items():
            with self.subTest(name):
                self.assertEqual(check(positions(*specs))["split_patterns"], [])

    def test_slow_cross_gap_jump_leaves_no_output(self):
        # Review PR #39 (a1abb65): a split across a long gap is silent. ~310 km in 23 h is
        # far below the review threshold, so there is no multi-track record and no reported
        # speed edge; the pair is only counted.
        out = check(positions(spec("00:00:00", NY), spec("23:00:00", FAR)))
        self.assertEqual(out["counts"]["episodes"], 2)
        self.assertEqual(out["multi_track"], [])
        self.assertEqual(out["counts"]["multi_track_records"], 0)
        self.assertEqual(out["speed_edges"], [])
        self.assertEqual(out["counts"]["edges_exceeding_review_threshold"], 0)
        self.assertEqual(out["counts"]["edges_clock_sensitive"], 0)
        self.assertEqual(out["counts"]["positive_dt_pairs_evaluated"], 1)

    def test_separate_windows_have_no_cross_window_edge(self):
        # The same two reports in separate windows: no state is carried, so nothing at all.
        for rows in (positions(spec("00:00:00", NY)), positions(spec("23:00:00", FAR))):
            out = check(rows)
            self.assertEqual(out["multi_track"], [])
            self.assertEqual(out["speed_edges"], [])
            self.assertEqual(out["counts"]["positive_dt_pairs_evaluated"], 0)

    def test_limitations_do_not_claim_a_cross_gap_edge_always_appears(self):
        # Review 4 of PR #39: the literal used to say a split leaves "only speed edges
        # across the gap", true only when that pair's speed exceeds the review threshold.
        # test_slow_cross_gap_jump_leaves_no_output shows a slow cross-gap pair leaves no
        # edge at all; bind the returned limitations text to that behaviour so the UI/report
        # cannot repeat the withdrawn claim.
        out = check(positions(spec("00:00:00", NY), spec("23:00:00", FAR)))
        self.assertEqual(out["speed_edges"], [])  # the withdrawn claim would require one
        text = " ".join(out["limitations"])
        self.assertNotIn("only speed edges across the gap", text)
        self.assertIn("review threshold", text)
        self.assertIn("slow cross-gap pair leaves no reported edge", text)
        self.assertIn("no cross-window edge exists", text)
        self.assertIn("exceeds_review_threshold", text)
        self.assertIn("clock_sensitive", text)

    def test_a_clock_sensitive_cross_gap_edge_is_reported_not_silent(self):
        # Re-review of 1b174b7: a 601 s gap whose nominal speed sits just above the review
        # threshold but whose clock-bounded lower bound (601 + 2*clock_tolerance_s) sits just
        # below it is reported as clock_sensitive, not silent and not exceeds_review_threshold.
        # The returned limitations must say an edge can land in either status, not just one.
        lat2 = NY[1] + 0.1392675081  # ~15,484.78 m due north of NY: nominal ~50.08 kn @601 s,
        out = check(positions(spec("00:00:00", NY),                        # lower bound ~49.92
                              spec("00:10:01", (NY[0], lat2))))
        [edge] = out["speed_edges"]
        self.assertEqual(edge["status"], "clock_sensitive")
        self.assertGreater(edge["implied_knots_nominal"], 50.0)
        self.assertLessEqual(edge["implied_knots_lower_bound"], 50.0)
        text = " ".join(out["limitations"])
        self.assertIn("clock_sensitive", text)
        self.assertIn("exceeds_review_threshold", text)

    def test_the_episode_gap_is_what_separates_them(self):
        base = [spec("00:00:00", NY), spec("00:01:00", NY), spec("00:02:00", NY),
                spec("00:03:00", FAR), spec("00:04:00", FAR), spec("00:05:00", FAR),
                spec("23:00:00", NY)]
        out = check(positions(*base), episode_max_gap_s=86_400.0)
        self.assertEqual(out["multi_track"][0]["status"], "persistent_multi_track_candidate")

    def test_repeated_same_time_conflicts_are_persistent_without_any_speed_claim(self):
        rows = positions(*(spec(t, p) for t in ("00:00:00", "00:02:00", "00:04:00")
                           for p in (NY, FAR)))
        out = check(rows)
        self.assertEqual(len(out["conflicts"]), 3)
        [record] = out["multi_track"]
        self.assertEqual(record["status"], "persistent_multi_track_candidate")
        # Review PR #39: points in one second are not time-ordered switches.
        self.assertEqual(record["track_switches"], 0)
        self.assertEqual(record["co_present_timestamps"], 3)
        self.assertTrue(all(e["endpoint_conflict"] for e in out["speed_edges"]))
        self.assertTrue(all(e["dt_s"] > 0 for e in out["speed_edges"]))

    def test_two_switches_are_required_by_default(self):
        rows = positions(*(spec(f"00:0{i}:00", NY if i < 3 else FAR) for i in range(6)))
        [record] = check(rows)["multi_track"]
        self.assertEqual(record["track_switches"], 1)
        self.assertEqual(record["co_present_timestamps"], 0)
        self.assertEqual(record["reasons"], ["persistence_below_min"])

    def test_two_conflicting_seconds_are_not_enough_co_presence(self):
        # Default co-presence needs as many distinct seconds as A-B-A switching (three).
        rows = positions(spec("00:00:00", NY), spec("00:01:00", NY), spec("00:01:00", FAR),
                         spec("00:02:00", NY), spec("00:02:00", FAR), spec("00:03:00", FAR))
        [record] = check(rows)["multi_track"]
        self.assertEqual(record["co_present_timestamps"], 2)
        self.assertEqual(record["track_switches"], 1)  # single-track seconds: NY ... FAR
        self.assertEqual(record["reasons"], ["persistence_below_min"])

    def test_switches_count_only_between_single_track_seconds(self):
        # {NY}, {NY,FAR}, {FAR}, {NY}, {FAR}: single-track seconds NY,FAR,NY,FAR.
        rows = positions(spec("00:00:00", NY), spec("00:01:00", NY), spec("00:01:00", FAR),
                         spec("00:02:00", FAR), spec("00:03:00", NY), spec("00:04:00", FAR))
        [record] = check(rows)["multi_track"]
        self.assertEqual(record["track_switches"], 3)
        self.assertEqual(record["co_present_timestamps"], 1)
        self.assertEqual(record["status"], "persistent_multi_track_candidate")

    def test_input_order_does_not_change_the_result(self):
        rows = positions(*(spec(f"00:{2 * i:02d}:00", NY if i % 2 == 0 else FAR)
                           for i in range(8)), spec("00:00:00", NY))
        shuffled = list(rows)
        random.Random(7).shuffle(shuffled)
        self.assertEqual(check(rows), check(shuffled))


class TestParamsAndLimits(unittest.TestCase):
    def test_params_come_from_config_keys(self):
        from ghost_ships.detectors.identity_evidence import params_from_config
        cfg = {"teleport_max_knots": 50.0, "identity_clock_tolerance_seconds": 1,
               "clone_window_minutes": 10, "clone_min_separation_meters": 50000,
               "clone_min_track_fixes": 3, "clone_min_alternations": 2,
               "identity_episode_max_gap_minutes": 10}
        p = params_from_config(cfg)
        self.assertEqual((p.review_max_knots, p.clock_tolerance_s, p.clone_window_s,
                          p.episode_max_gap_s), (50.0, 1.0, 600.0, 600.0))
        with self.assertRaisesRegex(ValueError, "clone_min_alternations"):
            params_from_config({k: v for k, v in cfg.items() if k != "clone_min_alternations"})

    def test_invalid_params_fail(self):
        for bad in ({"review_max_knots": 0}, {"clock_tolerance_s": -1},
                    {"episode_max_gap_s": 0},
                    {"clone_min_track_fixes": 0}, {"clone_min_alternations": 1.5}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                params(**bad)

    def test_design_config_declares_the_new_keys(self):
        config = (ROOT / "configs/config.yaml").read_text()
        for key in ("identity_clock_tolerance_seconds:", "clone_min_track_fixes:",
                    "clone_min_alternations:", "identity_episode_max_gap_minutes:"):
            self.assertIn(key, config)
        thresholds = (ROOT / "docs/thresholds.md").read_text()
        for key in ("identity_clock_tolerance_seconds", "clone_min_track_fixes",
                    "clone_min_alternations", "identity_episode_max_gap_minutes"):
            self.assertIn(key, thresholds)

    def test_every_result_states_its_limits(self):
        out = check(positions(spec("00:00:00", NY)))
        text = " ".join(out["limitations"]).lower()
        for phrase in ("not proof", "bad fix", "provider"):
            self.assertIn(phrase, text)


class TestStaticIdentity(unittest.TestCase):
    def bronze(self, *names):
        return project(*(spec(f"00:0{i}:00", NY, vessel_name=n)
                         for i, n in enumerate(names)))["bronze"]

    def test_names_are_normalised_for_counting_but_originals_kept(self):
        from ghost_ships.detectors.identity_evidence import static_identity_report
        report = static_identity_report(self.bronze("SEA  STAR", "sea star", "", "OTHER"),
                                        churn_enabled=False, churn_max_identities=5)
        name = report["vessels"][MMSI]["vessel_name"]
        self.assertEqual(name["original_values"], {"SEA  STAR": 1, "sea star": 1, "OTHER": 1})
        self.assertEqual(name["normalized_distinct"], 2)
        self.assertEqual(name["missing_reports"], 1)  # missing is never a new identity
        self.assertEqual(report["vessels"][MMSI]["identity_provenance"],
                         "provider_modified_possible")

    def test_churn_is_not_evaluated_while_disabled(self):
        from ghost_ships.detectors.identity_evidence import static_identity_report
        report = static_identity_report(self.bronze("A", "B", "C"), churn_enabled=False,
                                        churn_max_identities=1)
        self.assertEqual(report["vessels"][MMSI]["churn_status"], "not_evaluated")
        self.assertIn("identity_churn_enabled", report["churn_reason"])

    def test_enabled_churn_is_exploratory_and_still_carries_limits(self):
        from ghost_ships.detectors.identity_evidence import static_identity_report
        report = static_identity_report(self.bronze("A", "B", "C"), churn_enabled=True,
                                        churn_max_identities=1)
        self.assertEqual(report["vessels"][MMSI]["churn_status"], "exploratory_above_limit")
        text = " ".join(report["limitations"]).lower()
        self.assertIn("provider", text)
        self.assertIn("not recoverable", text)

    def test_quarantined_rows_are_rejected(self):
        from ghost_ships.detectors.identity_evidence import static_identity_report
        bad = adapt_row(["x"], source_date=DAY, source_sha256=SHA, ordinal=1)
        with self.assertRaisesRegex(ValueError, "bronze"):
            static_identity_report([bad], churn_enabled=False, churn_max_identities=5)


if __name__ == "__main__":
    unittest.main()


def run(rows, window=None, **overrides):
    from ghost_ships.detectors.identity_evidence import check_identity_evidence
    return check_identity_evidence(rows, params(**overrides), max_records=10_000, window=window)


def all_records(out):
    for key in ("duplicates", "conflicts", "speed_edges", "isolated_jumps", "multi_track",
                "split_patterns"):
        yield from out[key]


def rich_fixture():
    """Every record kind at least once, all on one day."""
    return positions(
        spec("00:00:00", NY), spec("00:00:00", NY),                          # duplicate
        spec("00:00:00", FAR, mmsi="366000001"), spec("00:00:00", NY, mmsi="366000001"),
        *(spec(f"01:{2 * i:02d}:00", NY if i % 2 == 0 else FAR, mmsi="366000002")
          for i in range(8)),                                                 # persistent
        spec("03:00:00", NY, mmsi="366000003"), spec("03:01:00", NY, mmsi="366000003"),
        spec("03:02:00", FAR, mmsi="366000003"), spec("03:03:00", NY, mmsi="366000003"),
        spec("03:04:00", NY, mmsi="366000003"),                               # isolated jump
        *(spec(t, p, mmsi="366000004") for t, p in (
            ("05:00:00", NY), ("05:01:00", NY), ("05:02:00", NY), ("05:40:00", FAR),
            ("05:41:00", FAR), ("05:42:00", FAR))))                           # split pattern


class TestEventIds(unittest.TestCase):
    """Stable event IDs (a remaining GS-08 gate): deterministic, unique, config-bound."""

    def test_every_record_has_a_unique_stable_id(self):
        out = run(rich_fixture())
        kinds = {k: len(out[k]) for k in ("duplicates", "conflicts", "speed_edges",
                                          "isolated_jumps", "multi_track", "split_patterns")}
        self.assertTrue(all(kinds.values()), kinds)  # fixture covers every kind
        ids = [r["event_id"] for r in all_records(out)]
        self.assertTrue(all(isinstance(i, str) and len(i) == 32 and
                            set(i) <= set("0123456789abcdef") for i in ids))
        self.assertEqual(len(ids), len(set(ids)))

    def test_ids_do_not_depend_on_input_order(self):
        rows = rich_fixture()
        shuffled = list(reversed(rows))
        self.assertEqual([r["event_id"] for r in all_records(run(rows))],
                         [r["event_id"] for r in all_records(run(shuffled))])

    def test_ids_change_with_settings_and_snapshot(self):
        rows = rich_fixture()
        base_ids = {r["event_id"] for r in all_records(run(rows))}
        other_cfg = {r["event_id"] for r in all_records(run(rows, clock_tolerance_s=2.0))}
        self.assertFalse(base_ids & other_cfg)
        resnap = [{**r, "source_snapshot": "c" * 64} for r in rows]
        self.assertFalse(base_ids & {r["event_id"] for r in all_records(run(resnap))})

    def test_result_names_detector_version_and_config_hash(self):
        out = run(rich_fixture())
        self.assertEqual(out["detector"], "gs08_identity_evidence")
        self.assertRegex(out["detector_version"], r"^gs08-")
        self.assertRegex(out["config_hash"], r"^[0-9a-f]{16}$")
        self.assertNotEqual(out["config_hash"],
                            run(rich_fixture(), clock_tolerance_s=2.0)["config_hash"])
        self.assertEqual(run([])["config_hash"], out["config_hash"])


class TestWindowCensoring(unittest.TestCase):
    """Patterns cut by the input window are flagged, not silently treated as complete."""

    WINDOW = (f"{DAY}T00:00:00Z", f"{DAY}T06:00:00Z")

    def test_without_a_window_censoring_is_not_evaluated(self):
        out = run(rich_fixture())
        self.assertEqual(out["window"], {"start": None, "end": None, "evaluated": False})
        for r in out["multi_track"] + out["split_patterns"]:
            self.assertIsNone(r["left_censored"])
            self.assertIsNone(r["right_censored"])
        self.assertEqual(out["counts"]["episodes_left_censored"], 0)
        self.assertEqual(out["counts"]["episodes_right_censored"], 0)

    def test_episodes_near_the_window_edges_are_flagged(self):
        # vessel A starts at the window start; vessel B ends 5 min before the window end;
        # vessel C sits in the middle.
        rows = positions(
            *(spec(f"00:0{i}:00", NY if i % 2 == 0 else FAR, mmsi="366000010")
              for i in range(8)),
            *(spec(f"05:{50 + i}:00", NY if i % 2 == 0 else FAR, mmsi="366000011")
              for i in range(6)),
            *(spec(f"03:0{i}:00", NY if i % 2 == 0 else FAR, mmsi="366000012")
              for i in range(8)))
        out = run(rows, window=self.WINDOW)
        flags = {r["mmsi"]: (r["left_censored"], r["right_censored"]) for r in out["multi_track"]}
        self.assertEqual(flags, {"366000010": (True, False), "366000011": (False, True),
                                 "366000012": (False, False)})
        self.assertEqual(out["window"], {"start": self.WINDOW[0], "end": self.WINDOW[1],
                                         "evaluated": True})
        self.assertEqual(out["counts"]["episodes_left_censored"], 1)
        self.assertEqual(out["counts"]["episodes_right_censored"], 1)

    def test_single_track_episodes_at_the_edges_are_counted(self):
        # No record of any kind, but the edge episodes are visible in the counts.
        rows = positions(spec("00:01:00", NY), spec("00:02:00", NY),
                         spec("05:58:00", FAR, mmsi="366000020"))
        out = run(rows, window=self.WINDOW)
        self.assertEqual(out["multi_track"], [])
        self.assertEqual(out["counts"]["episodes_left_censored"], 1)
        self.assertEqual(out["counts"]["episodes_right_censored"], 1)

    def test_split_records_carry_edge_flags(self):
        # The split pattern's last report is 05:42: 8 min before a 05:50 window end is
        # within the 10 min episode gap (censored); 18 min before 06:00 is not.
        near = (f"{DAY}T00:00:00Z", f"{DAY}T05:50:00Z")
        [split] = run(rich_fixture(), window=near)["split_patterns"]
        self.assertEqual((split["left_censored"], split["right_censored"]), (False, True))
        [split] = run(rich_fixture(), window=self.WINDOW)["split_patterns"]
        self.assertEqual((split["left_censored"], split["right_censored"]), (False, False))

    def test_censoring_does_not_change_ids_or_statuses(self):
        a, b = run(rich_fixture()), run(rich_fixture(), window=self.WINDOW)
        strip = ("left_censored", "right_censored")
        self.assertEqual([{k: v for k, v in r.items() if k not in strip} for r in all_records(a)],
                         [{k: v for k, v in r.items() if k not in strip} for r in all_records(b)])

    def test_rows_outside_the_window_fail_closed(self):
        with self.assertRaisesRegex(ValueError, "window"):
            run(positions(spec("07:00:00", NY)), window=self.WINDOW)

    def test_malformed_windows_fail_closed(self):
        rows = positions(spec("00:01:00", NY))
        for bad in ((self.WINDOW[1], self.WINDOW[0]), (self.WINDOW[0], self.WINDOW[0]),
                    ("2024-01-02 00:00:00", self.WINDOW[1]), (self.WINDOW[0],)):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "window"):
                run(rows, window=bad)
