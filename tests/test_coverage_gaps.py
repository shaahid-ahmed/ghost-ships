"""GS-06 Q1 reference detector: coverage-qualified gaps, written test-first.

Synthetic fixtures only (no AIS data). They pin the semantics the Spark job must match:
heard_at timeline, distinct peers excluding the focal vessel, prior-only weekly baseline,
abstention (unknown), censoring, chunk parity and stable identities.
"""
from datetime import datetime, timezone
from pathlib import Path
import re
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.detectors import coverage_gaps as cg  # noqa: E402
from ghost_ships.detectors.coverage_gaps import Receipt  # noqa: E402

DAY, WEEK = 86400, 7 * 86400
T0 = int(datetime(2024, 2, 5, 10, 0, tzinfo=timezone.utc).timestamp())  # gap start (Mon 10:00 UTC)
GAP = 2 * 3600
LAT, LON = 40.50, -73.90
FOCAL = "367000001"


def load_cfg():
    """Thresholds come from configs/config.yaml; never restated in tests or code."""
    cfg = {}
    for line in (ROOT / "configs/config.yaml").read_text().splitlines():
        m = re.match(r"^([a-z_]+):\s*([0-9.]+)\s*(#.*)?$", line)
        if m:
            cfg[m.group(1)] = float(m.group(2)) if "." in m.group(2) else int(m.group(2))
    return cfg


CFG = load_cfg()


def peers(n, t0, t1, step=300, lat=LAT, lon=LON, first=100):
    return [Receipt(f"3670{first + i:05d}", t, lat + 0.001 * i, lon) for i in range(n)
            for t in range(t0, t1, step)]


def focal_track(t_start=T0, t_end=T0 + GAP, lat2=LAT, lon2=LON + 0.01):
    before = [Receipt(FOCAL, t, LAT, LON) for t in range(t_start - 1800, t_start + 1, 60)]
    after = [Receipt(FOCAL, t, lat2, lon2) for t in range(t_end, t_end + 1800, 60)]
    return before + after


def scenario(now=8, base=8, weeks=4, gap=GAP):
    rx = focal_track(T0, T0 + gap)
    rx += peers(now, T0 - 1800, T0 + gap + 1800)
    for k in range(1, weeks + 1):
        rx += peers(base, T0 - k * WEEK - 1800, T0 + gap + 1800 - k * WEEK)
    return rx


def days_between(a, b):
    out, t = set(), a - a % DAY
    while t < b:
        out.add(datetime.fromtimestamp(t, tz=timezone.utc).strftime("%Y-%m-%d"))
        t += DAY
    return out


WIN = (T0 - 29 * DAY, T0 + 2 * DAY)
ALL_DAYS = days_between(*WIN)


def run(rx, cfg=CFG, window=WIN, days=ALL_DAYS):
    events = cg.detect(rx, cfg, window_start=window[0], window_end=window[1], available_days=days)
    return [e for e in events if e["participants"] == [FOCAL]]


def closed(events):
    return [e for e in events if e["status"] == "final"]


class TestGapExtraction(unittest.TestCase):
    def test_threshold_is_strictly_greater_than_configured_minutes(self):
        limit = CFG["dark_gap_min_minutes"] * 60
        self.assertEqual(closed(run(focal_track(T0, T0 + limit))), [])
        self.assertEqual(len(closed(run(focal_track(T0, T0 + limit + 1)))), 1)

    def test_bad_coordinate_receipt_is_still_heard_and_breaks_the_gap(self):
        rx = scenario()
        rx.append(Receipt(FOCAL, T0 + GAP // 2, None, None))  # heard, position unusable
        gaps = closed(run(rx))
        self.assertEqual(gaps, [], "a 1 h + 1 h split cannot become one 2 h gap")

    def test_duplicate_receipts_at_one_time_are_one_heard_point(self):
        rx = scenario() + [Receipt(FOCAL, T0, LAT, LON)]
        self.assertEqual(len(closed(run(rx))), 1)

    def test_geometry_is_known_endpoints_only(self):
        e = closed(run(scenario()))[0]
        self.assertEqual(e["geometry"]["type"], "MultiPoint")
        self.assertEqual(e["geometry"]["coordinates"], [[LON, LAT], [LON + 0.01, LAT]])
        self.assertEqual(e["evidence"]["duration_minutes"], GAP / 60)


class TestCoverageQualification(unittest.TestCase):
    def test_focal_only_omission_in_busy_well_baselined_area_is_supported(self):
        e = closed(run(scenario(now=8, base=8)))[0]
        self.assertEqual(e["coverage_status"], "supported", e["evidence"])
        self.assertGreaterEqual(e["evidence"]["supported_fraction"], CFG["coverage_min_supported_fraction"])
        self.assertEqual(e["evidence"]["baseline_windows"], 4)

    def test_simultaneous_local_outage_is_not_supported(self):
        rx = [r for r in scenario() if not (r.mmsi != FOCAL and T0 < r.t < T0 + GAP)]
        e = closed(run(rx))[0]
        self.assertEqual(e["coverage_status"], "coverage_drop", e["evidence"])

    def test_sparse_normal_traffic_abstains(self):
        e = closed(run(scenario(now=2, base=2)))[0]
        self.assertEqual(e["coverage_status"], "unknown")
        self.assertIn("sparse_peers", e["evidence"]["reasons"])

    def test_focal_vessel_never_counts_as_its_own_peer(self):
        e = closed(run(scenario(now=0, base=0)))[0]
        self.assertTrue(all(c == 0 for c in e["evidence"]["peer_counts"]), e["evidence"]["peer_counts"])

    def test_repeated_messages_from_one_peer_count_once(self):
        rx = focal_track() + peers(1, T0 - 1800, T0 + GAP + 1800, step=5)
        e = closed(run(rx))[0]
        self.assertTrue(all(c <= 1 for c in e["evidence"]["peer_counts"]))

    def test_peers_outside_the_endpoint_neighbourhood_do_not_count(self):
        far = CFG["coverage_radius_km"] / 111.0 * 1.5  # degrees of latitude beyond the radius
        rx = focal_track() + peers(8, T0 - 1800, T0 + GAP + 1800, lat=LAT + far)
        self.assertTrue(all(c == 0 for c in closed(run(rx))[0]["evidence"]["peer_counts"]))

    def test_baseline_uses_earlier_data_only(self):
        rx = scenario(now=8, base=0, weeks=0)
        rx += [Receipt(r.mmsi, r.t + 2 * WEEK, r.lat, r.lon) for r in peers(8, T0 - 1800, T0 + GAP + 1800)]
        win = (T0 - DAY, T0 + 3 * WEEK)  # no earlier weeks observed; only later ones are busy
        e = closed(run(rx, window=win, days=days_between(*win)))[0]
        self.assertEqual(e["coverage_status"], "unknown")
        self.assertIn("insufficient_baseline", e["evidence"]["reasons"])

    def test_future_records_cannot_change_a_past_classification(self):
        base = closed(run(scenario()))[0]
        later = scenario() + peers(20, T0 + 3 * DAY, T0 + 3 * DAY + 3600, first=500)
        win = (WIN[0], T0 + 4 * DAY)
        again = closed(run(later, window=win, days=days_between(*win)))[0]
        for key in ("coverage_status", "event_id"):
            self.assertEqual(base[key], again[key])

    def test_zero_baseline_is_unknown_not_supported(self):
        e = closed(run(scenario(now=8, base=0)))[0]
        self.assertEqual(e["coverage_status"], "unknown")
        self.assertIn("zero_baseline", e["evidence"]["reasons"])

    def test_missing_source_day_during_gap_is_unknown(self):
        gap_day = datetime.fromtimestamp(T0, tz=timezone.utc).strftime("%Y-%m-%d")
        e = closed(run(scenario(), days=ALL_DAYS - {gap_day}))[0]
        self.assertEqual(e["coverage_status"], "unknown")
        self.assertIn("ingestion_hole", e["evidence"]["reasons"])

    def test_far_apart_endpoints_abstain(self):
        km = CFG["coverage_max_endpoint_separation_km"] * 2
        rx = scenario()
        rx = [r for r in rx if not (r.mmsi == FOCAL and r.t >= T0 + GAP)]
        rx += [Receipt(FOCAL, t, LAT + km / 111.0, LON) for t in range(T0 + GAP, T0 + GAP + 1800, 60)]
        e = closed(run(rx))[0]
        self.assertEqual(e["coverage_status"], "unknown")
        self.assertIn("endpoints_far_apart", e["evidence"]["reasons"])

    def test_endpoint_without_position_abstains(self):
        rx = [r for r in scenario() if not (r.mmsi == FOCAL and r.t == T0 + GAP)]
        rx.append(Receipt(FOCAL, T0 + GAP, None, None))
        e = closed(run(rx))[0]
        self.assertEqual(e["coverage_status"], "unknown")
        self.assertIn("endpoint_no_position", e["evidence"]["reasons"])
        self.assertIsNone(e["geometry"])
        self.assertIn("no single location", e["limitations"].lower())

    def test_long_gap_is_retained_as_unknown(self):
        hours = CFG["dark_gap_max_review_hours"] + 1
        e = closed(run(scenario(gap=hours * 3600)))[0]
        self.assertEqual(e["coverage_status"], "unknown")
        self.assertIn("long_gap", e["evidence"]["reasons"])



class TestReviewFindings(unittest.TestCase):
    """PR #27 review: boundary clipping, both-endpoint evidence, same-time conflicts."""

    def test_peer_reports_outside_the_silence_in_edge_bins_do_not_count(self):
        start, end = T0 + 5 * 60, T0 + 66 * 60  # 10:05 -> 11:06 (61 min), both edges mid-bin
        rx = focal_track(start, end)
        rx += peers(8, start - 4 * 60, start, step=60)            # 10:01-10:04, before the silence
        rx += peers(8, end + 60, end + 9 * 60, step=60, first=200)  # 11:06-11:13, after the return
        e = closed(run(rx))[0]
        self.assertEqual(e["evidence"]["peer_counts"], [0] * len(e["evidence"]["peer_counts"]), e["evidence"])

    def test_baseline_weeks_are_clipped_the_same_way(self):
        start, end = T0 + 5 * 60, T0 + 66 * 60
        rx = focal_track(start, end) + peers(8, start + 60, end, step=60)
        for k in range(1, 5):  # baseline peers only outside the shifted silence
            rx += peers(8, end + 60 - k * WEEK, end + 9 * 60 - k * WEEK, step=60, first=300)
        e = closed(run(rx))[0]
        self.assertEqual(e["coverage_status"], "unknown")
        self.assertIn("zero_baseline", e["evidence"]["reasons"])

    def test_peers_near_only_one_endpoint_do_not_support_the_gap(self):
        sep_km = 8.0
        b_lat = LAT + sep_km / 111.0
        rx = [r for r in scenario(now=0, base=0) if r.mmsi == FOCAL and r.t <= T0]
        rx += [Receipt(FOCAL, t, b_lat, LON) for t in range(T0 + GAP, T0 + GAP + 1800, 60)]
        far_side = LAT - 9.0 / 111.0  # within 10 km of A, about 17 km from B
        rx += peers(8, T0 - 1800, T0 + GAP + 1800, lat=far_side)
        for k in range(1, 5):
            rx += peers(8, T0 - k * WEEK - 1800, T0 + GAP + 1800 - k * WEEK, lat=far_side)
        e = closed(run(rx))[0]
        self.assertNotEqual(e["coverage_status"], "supported", e["evidence"])
        self.assertTrue(all(c == 0 for c in e["evidence"]["peer_counts"]))

    def test_contradictory_same_time_endpoint_abstains_without_geometry(self):
        rx = scenario() + [Receipt(FOCAL, T0, LAT, LON - 0.005)]  # second, different fix at gap start
        e = closed(run(rx))[0]
        self.assertEqual(e["coverage_status"], "unknown")
        self.assertIn("endpoint_conflict", e["evidence"]["reasons"])
        self.assertIsNone(e["geometry"])
        again = closed(run(list(reversed(rx))))[0]
        self.assertEqual((e["event_id"], e["evidence"]["reasons"]), (again["event_id"], again["evidence"]["reasons"]))

    def test_identical_same_time_fixes_are_not_a_conflict(self):
        e = closed(run(scenario() + [Receipt(FOCAL, T0, LAT, LON)]))[0]
        self.assertEqual(e["coverage_status"], "supported")

class TestCensoringAndParity(unittest.TestCase):
    def test_silence_at_window_end_is_right_censored_not_a_closed_gap(self):
        rx = [r for r in focal_track() if r.t <= T0]
        events = run(rx, window=(WIN[0], T0 + 3 * 3600))
        self.assertEqual(closed(events), [])
        cens = [e for e in events if e["status"] == "censored"]
        self.assertEqual(len(cens), 1)
        self.assertIsNone(cens[0]["window_end"])
        self.assertEqual(cens[0]["coverage_status"], "unknown")

    def test_chunked_processing_matches_global_sort(self):
        rx = scenario() + focal_track(T0 + DAY - 1800, T0 + DAY + 3 * 3600)
        whole = cg.detect(rx, CFG, window_start=WIN[0], window_end=WIN[1], available_days=ALL_DAYS)
        chunks = {}
        for r in rx:
            chunks.setdefault(r.t // DAY, []).append(r)
        split = cg.detect_chunked([chunks[k] for k in sorted(chunks)], CFG, window_start=WIN[0],
                                  window_end=WIN[1], available_days=ALL_DAYS)
        key = lambda e: e["event_id"] or e["alert_id"]
        self.assertEqual(sorted(map(key, whole)), sorted(map(key, split)))
        self.assertEqual({key(e): e["coverage_status"] for e in whole},
                         {key(e): e["coverage_status"] for e in split})

    def test_event_identity_is_stable_and_config_bound(self):
        rx = scenario()
        a = closed(run(rx))[0]
        b = closed(run(list(reversed(rx))))[0]
        self.assertEqual(a["event_id"], b["event_id"])
        changed = dict(CFG, coverage_min_distinct_peers=CFG["coverage_min_distinct_peers"] + 1)
        self.assertNotEqual(a["event_id"], closed(run(rx, cfg=changed))[0]["event_id"])

    def test_missing_threshold_fails_closed(self):
        bad = {k: v for k, v in CFG.items() if k != "coverage_radius_km"}
        with self.assertRaisesRegex(KeyError, "coverage_radius_km"):
            cg.detect(scenario(), bad, window_start=WIN[0], window_end=WIN[1], available_days=ALL_DAYS)

    def test_event_contract_fields_and_language(self):
        e = closed(run(scenario()))[0]
        for k in ("event_id", "alert_id", "detector", "detector_version", "config_hash", "participants",
                  "window_start", "window_end", "event_date", "geometry", "status", "coverage_status",
                  "evidence", "evidence_refs", "triage_score", "limitations"):
            self.assertIn(k, e)
        self.assertIsNone(e["triage_score"])
        self.assertIn(e["coverage_status"], cg.COVERAGE_STATES)
        low = e["limitations"].lower()
        for word in ("illegal", "intentional", "dark ship", "smuggl"):
            self.assertNotIn(word, low)


if __name__ == "__main__":
    unittest.main()
