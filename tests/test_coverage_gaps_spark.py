"""GS-06 acceptance: global-sort oracle vs partitioned Spark run must agree event for event.

Skipped (not failed) when pyspark or Java is absent, so the stdlib CI job still runs anywhere;
the spark-parity CI job installs requirements-dev.lock and runs these for real.
Every scenario from test_coverage_gaps plus a seeded random stress set is compared on the
complete event dicts (ids, states, evidence lists, geometry, limitations), not just counts.
"""
from importlib.util import find_spec
import os
from pathlib import Path
import random
import shutil
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))

import test_coverage_gaps as base  # noqa: E402  (module only: its TestCases are not re-run here)
from ghost_ships.detectors import coverage_gaps as cg  # noqa: E402
from ghost_ships.detectors.coverage_gaps import Receipt  # noqa: E402

HAVE_SPARK = find_spec("pyspark") is not None and shutil.which("java") is not None
B, DAY, WEEK, T0, GAP, LAT, LON, FOCAL = (base, base.DAY, base.WEEK, base.T0, base.GAP, base.LAT,
                                          base.LON, base.FOCAL)


def scenarios():
    """(name, receipts, window, days, cfg) covering every oracle test case."""
    w, d, cfg = B.WIN, B.ALL_DAYS, B.CFG
    sc = B.scenario
    out = [
        ("supported", sc(), w, d, cfg),
        ("threshold_equal", B.focal_track(T0, T0 + cfg["dark_gap_min_minutes"] * 60), w, d, cfg),
        ("threshold_plus_one", B.focal_track(T0, T0 + cfg["dark_gap_min_minutes"] * 60 + 1), w, d, cfg),
        ("bad_coordinate_breaks_gap", sc() + [Receipt(FOCAL, T0 + GAP // 2, None, None)], w, d, cfg),
        ("duplicate_receipt", sc() + [Receipt(FOCAL, T0, LAT, LON)], w, d, cfg),
        ("local_outage", [r for r in sc() if not (r.mmsi != FOCAL and T0 < r.t < T0 + GAP)], w, d, cfg),
        ("sparse", sc(now=2, base=2), w, d, cfg),
        ("no_peers", sc(now=0, base=0), w, d, cfg),
        ("repeated_peer", B.focal_track() + B.peers(1, T0 - 1800, T0 + GAP + 1800, step=5), w, d, cfg),
        ("far_peers", B.focal_track() + B.peers(8, T0 - 1800, T0 + GAP + 1800,
                                                lat=LAT + cfg["coverage_radius_km"] / 111.0 * 1.5), w, d, cfg),
        ("zero_baseline", sc(now=8, base=0), w, d, cfg),
        ("ingestion_hole", sc(), w, d - {cg._day(T0)}, cfg),
        ("long_gap", sc(gap=(cfg["dark_gap_max_review_hours"] + 1) * 3600), w, d, cfg),
        ("contradictory_endpoint", sc() + [Receipt(FOCAL, T0, LAT, LON - 0.005)], w, d, cfg),
        ("censored", [r for r in B.focal_track() if r.t <= T0], (w[0], T0 + 3 * 3600), d, cfg),
        ("two_days", sc() + B.focal_track(T0 + DAY - 1800, T0 + DAY + 3 * 3600), w, d, cfg),
        ("stricter_config", sc(), w, d, dict(cfg, coverage_min_distinct_peers=cfg["coverage_min_distinct_peers"] + 1)),
    ]
    later = B.scenario(now=8, base=0, weeks=0)
    later += [Receipt(r.mmsi, r.t + 2 * WEEK, r.lat, r.lon) for r in B.peers(8, T0 - 1800, T0 + GAP + 1800)]
    lw = (T0 - DAY, T0 + 3 * WEEK)
    out.append(("future_only_baseline", later, lw, B.days_between(*lw), cfg))
    far = [r for r in sc() if not (r.mmsi == FOCAL and r.t >= T0 + GAP)]
    km = cfg["coverage_max_endpoint_separation_km"] * 2
    far += [Receipt(FOCAL, t, LAT + km / 111.0, LON) for t in range(T0 + GAP, T0 + GAP + 1800, 60)]
    out.append(("endpoints_far_apart", far, w, d, cfg))
    nopos = [r for r in sc() if not (r.mmsi == FOCAL and r.t == T0 + GAP)] + [Receipt(FOCAL, T0 + GAP, None, None)]
    out.append(("endpoint_no_position", nopos, w, d, cfg))
    s, e = T0 + 5 * 60, T0 + 66 * 60
    edge = B.focal_track(s, e) + B.peers(8, s - 240, s, step=60) + B.peers(8, e + 60, e + 540, step=60, first=200)
    out.append(("edge_bins_clipped", edge, w, d, cfg))
    clip = B.focal_track(s, e) + B.peers(8, s + 60, e, step=60)
    for k in range(1, 5):
        clip += B.peers(8, e + 60 - k * WEEK, e + 540 - k * WEEK, step=60, first=300)
    out.append(("baseline_weeks_clipped", clip, w, d, cfg))
    b_lat, side = LAT + 8.0 / 111.0, LAT - 9.0 / 111.0
    one = [r for r in sc(now=0, base=0) if r.mmsi == FOCAL and r.t <= T0]
    one += [Receipt(FOCAL, t, b_lat, LON) for t in range(T0 + GAP, T0 + GAP + 1800, 60)]
    one += B.peers(8, T0 - 1800, T0 + GAP + 1800, lat=side)
    for k in range(1, 5):
        one += B.peers(8, T0 - k * WEEK - 1800, T0 + GAP + 1800 - k * WEEK, lat=side)
    out.append(("peers_near_one_endpoint", one, w, d, cfg))
    return out


def random_receipts(seed, vessels=25, days=30):
    """Many vessels with random silences, bad fixes, duplicates and same-second conflicts."""
    rng = random.Random(seed)
    start = T0 - (days - 2) * DAY
    rx = []
    for v in range(vessels):
        mmsi = f"36{seed:02d}{v:05d}"
        t = start + rng.randrange(0, 3600)
        lat, lon = LAT + rng.uniform(-0.15, 0.15), LON + rng.uniform(-0.15, 0.15)
        while t < T0 + DAY:
            roll = rng.random()
            if roll < 0.03:
                rx.append(Receipt(mmsi, t, None, None))
            elif roll < 0.05:
                rx.append(Receipt(mmsi, t, 95.0, lon))  # invalid latitude: heard, no position
            else:
                rx.append(Receipt(mmsi, t, round(lat, 5), round(lon, 5)))
                if roll > 0.995:
                    rx.append(Receipt(mmsi, t, round(lat + 0.01, 5), round(lon, 5)))  # conflict
                elif roll > 0.99:
                    rx.append(Receipt(mmsi, t, round(lat, 5), round(lon, 5)))  # duplicate
            lat += rng.uniform(-0.003, 0.003)
            lon += rng.uniform(-0.003, 0.003)
            t += rng.choice((60, 120, 180, 300)) if rng.random() > 0.01 else rng.randrange(3700, 30000)
    window = (start, T0 + DAY + 4 * 3600)
    return rx, window, B.days_between(*window)


@unittest.skipUnless(HAVE_SPARK, "pyspark/Java not installed (pip install --require-hashes -r requirements-dev.lock)")
class TestSparkOracleParity(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)  # workers = driver interpreter
        from pyspark.sql import SparkSession
        from ghost_ships.detectors import coverage_gaps_spark as cgs
        cls.cgs = cgs
        cls.spark = (SparkSession.builder.master("local[2]").appName("gs06-parity")
                     .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "4").config("spark.ui.showConsoleProgress", "false")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def both(self, rx, window, days, cfg, distance="builtin", snapshot="snap-test"):
        want = cg.detect(rx, cfg, window_start=window[0], window_end=window[1], available_days=days,
                         source_snapshot=snapshot)
        df = self.cgs.detect_spark(self.spark, self.cgs.receipts_frame(self.spark, rx), cfg,
                                   window_start=window[0], window_end=window[1], available_days=days,
                                   source_snapshot=snapshot, distance=distance)
        return want, self.cgs.collect_events(df)

    def test_every_oracle_scenario_matches_exactly(self):
        for name, rx, window, days, cfg in scenarios():
            with self.subTest(scenario=name):
                want, got = self.both(rx, window, days, cfg)
                self.assertEqual(got, want)

    def test_scenarios_cover_all_three_states_and_every_reason(self):
        states, reasons = set(), set()
        for _, rx, window, days, cfg in scenarios():
            for e in cg.detect(rx, cfg, window_start=window[0], window_end=window[1], available_days=days):
                states.add(e["coverage_status"])
                reasons.update(e["evidence"]["reasons"])
        self.assertEqual(states, set(cg.COVERAGE_STATES))
        self.assertTrue({"long_gap", "ingestion_hole", "endpoint_conflict", "endpoint_no_position",
                         "endpoints_far_apart", "insufficient_baseline", "zero_baseline", "sparse_peers",
                         "right_censored"} <= reasons, reasons)

    def test_python_udf_distance_matches_builtin_and_oracle(self):
        for name, rx, window, days, cfg in scenarios()[:6]:
            with self.subTest(scenario=name):
                want, got = self.both(rx, window, days, cfg, distance="udf")
                self.assertEqual(got, want)

    def test_random_multi_vessel_data_matches_exactly(self):
        for seed in (1, 2, 3):
            rx, window, days = random_receipts(seed)
            with self.subTest(seed=seed):
                want, got = self.both(rx, window, days, B.CFG)
                self.assertGreater(len(want), 20)
                self.assertEqual(got, want)

    def test_result_does_not_depend_on_partitioning_or_input_order(self):
        rx, window, days = random_receipts(4)
        want = cg.detect(rx, B.CFG, window_start=window[0], window_end=window[1], available_days=days)
        for parts in (1, 7):
            self.spark.conf.set("spark.sql.shuffle.partitions", str(parts))
            try:
                df = self.cgs.receipts_frame(self.spark, list(reversed(rx))).repartition(parts)
                got = self.cgs.collect_events(self.cgs.detect_spark(
                    self.spark, df, B.CFG, window_start=window[0], window_end=window[1], available_days=days))
            finally:
                self.spark.conf.set("spark.sql.shuffle.partitions", "4")
            with self.subTest(partitions=parts):
                self.assertEqual(got, want)

    def test_missing_threshold_fails_closed_before_spark_work(self):
        bad = {k: v for k, v in B.CFG.items() if k != "coverage_radius_km"}
        with self.assertRaisesRegex(KeyError, "coverage_radius_km"):
            self.cgs.detect_spark(self.spark, None, bad, window_start=0, window_end=1, available_days=())

    def test_missing_input_column_is_rejected(self):
        df = self.spark.createDataFrame([("1", 0, 1.0)], "mmsi string, t long, lat double")
        with self.assertRaisesRegex(ValueError, "lon"):
            self.cgs.detect_spark(self.spark, df, B.CFG, window_start=0, window_end=1, available_days=())


if __name__ == "__main__":
    unittest.main()
