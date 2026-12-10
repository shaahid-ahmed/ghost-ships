"""GS-08 on Spark: the MMSI-partitioned run must equal the pure-Python reference exactly.

Skipped (not failed) when pyspark or Java is absent, so the stdlib CI job runs anywhere;
`make test-spark` and the spark-parity CI job install requirements-dev.lock and run these.
Results are compared as complete dicts (every list, record and count), not just counts.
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

import test_identity_evidence as base  # noqa: E402  (module only: its TestCases are not re-run)
from ghost_ships.detectors.identity_evidence import check_identity_evidence  # noqa: E402

HAVE_SPARK = find_spec("pyspark") is not None and shutil.which("java") is not None
NY, FAR, spec = base.NY, base.FAR, base.spec


def hms(s):
    return f"{s // 3600:02d}:{s % 3600 // 60:02d}:{s % 60:02d}"


def scenario_specs():
    """Every persistence/duplicate/conflict pattern from the reference tests, one MMSI each."""
    out = []
    m = iter(range(368_100_000, 368_200_000))
    def mm():
        return str(next(m))
    a = mm(); out += [spec(f"00:{2 * i:02d}:00", NY if i % 2 == 0 else FAR, mmsi=a) for i in range(8)]
    a = mm(); out += [spec(t, p, mmsi=a) for t in ("00:00:00", "00:02:00", "00:04:00") for p in (NY, FAR)]
    a = mm(); out += [spec("00:00:00", NY, mmsi=a), spec("00:00:00", NY, mmsi=a),
                      spec("00:00:00", FAR, mmsi=a)]
    a = mm(); out += [spec("00:00:00", NY, mmsi=a), spec("00:00:01", (NY[0], NY[1] + 0.00036), mmsi=a)]
    a = mm(); out += [spec(f"00:0{i}:00", NY if i in (0, 1, 3, 4) else FAR, mmsi=a) for i in range(5)]
    a = mm(); out += [spec(x, p, mmsi=a) for x, p in (("00:00:00", NY), ("00:01:00", NY),
                      ("00:02:00", NY), ("00:03:00", FAR), ("00:04:00", FAR), ("00:05:00", FAR),
                      ("23:00:00", NY))]
    a = mm(); out += [spec(x, NY if i % 2 == 0 else FAR, mmsi=a) for i, x in
                      enumerate(("00:00:00", "00:30:00", "01:00:00", "01:30:00"))]
    a = mm(); out += [spec("00:00:00", NY, mmsi=a, sog="1.0"), spec("00:00:00", NY, mmsi=a, sog="2.0")]
    return out


def random_specs(seed=2024, vessels=40):
    rng = random.Random(seed)
    out = []
    for v in range(vessels):
        mmsi = str(368_300_000 + v)
        lon, lat = -74.0 + rng.uniform(-2, 2), 40.0 + rng.uniform(-2, 2)
        t = rng.randrange(0, 3600)
        for _ in range(rng.randrange(5, 60)):
            if t >= 86_399:
                break
            r = rng.random()
            point = (round(lon, 5), round(lat, 5))
            if r < 0.05:
                point = (round(lon + 3, 5), round(lat + 2, 5))  # far jump or second transmitter
            out.append(spec(hms(t), point, mmsi=mmsi))
            if r > 0.95:
                out.append(spec(hms(t), point, mmsi=mmsi))  # exact duplicate
            elif 0.90 < r <= 0.95:
                out.append(spec(hms(t), (round(lon - 2, 5), round(lat, 5)), mmsi=mmsi))  # conflict
            lon += rng.uniform(-0.01, 0.01)
            lat += rng.uniform(-0.01, 0.01)
            t += rng.choice((1, 2, 30, 60, 120, 600, 1200, 7200))
    return out


@unittest.skipUnless(HAVE_SPARK, "pyspark/Java not installed (pip install --require-hashes -r requirements-dev.lock)")
class TestIdentitySparkParity(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        from pyspark.sql import SparkSession
        from ghost_ships.detectors import identity_evidence_spark as ies
        cls.ies = ies
        cls.spark = (SparkSession.builder.master("local[2]").appName("gs08-parity")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "4")
                     .config("spark.ui.showConsoleProgress", "false").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def run_spark(self, rows, partitions, **overrides):
        df = self.ies.positions_frame(self.spark, rows, max_rows=100_000)
        return self.ies.check_identity_evidence_spark(
            df, base.params(**overrides), max_records_per_mmsi=100_000, num_partitions=partitions)

    def assert_parity(self, rows, **overrides):
        want = check_identity_evidence(rows, base.params(**overrides), max_records=100_000)
        for n in (1, 3, 8):
            with self.subTest(partitions=n):
                self.assertEqual(self.run_spark(rows, n, **overrides), want)
        return want

    def test_every_reference_scenario(self):
        want = self.assert_parity(base.positions(*scenario_specs()))
        c = want["counts"]
        for key in ("duplicate_groups", "conflict_groups", "duplicate_groups_in_conflict",
                    "edges_exceeding_review_threshold", "edges_clock_sensitive",
                    "isolated_jumps", "persistent_candidates"):
            self.assertGreater(c[key], 0, key)  # the fixture exercises every path

    def test_seeded_random_vessels(self):
        rows = base.positions(*random_specs())
        self.assertGreater(len({r["mmsi"] for r in rows}), 30)
        self.assert_parity(rows)

    def test_changed_settings_are_honoured(self):
        self.assert_parity(base.positions(*scenario_specs()), episode_max_gap_s=86_400.0,
                           clock_tolerance_s=0.0)

    def test_empty_input(self):
        self.assertEqual(self.run_spark([], 2), check_identity_evidence([], base.params(),
                                                                        max_records=1))

    def test_mixed_snapshots_fail_closed(self):
        rows = base.positions(spec("00:00:00", NY), spec("00:01:00", NY, mmsi="366999999"))
        rows[1] = {**rows[1], "source_snapshot": "c" * 64}
        with self.assertRaisesRegex(ValueError, "source_snapshot"):
            self.run_spark(rows, 2)

    def test_two_digests_for_one_day_fail_closed(self):
        rows = base.positions(spec("00:00:00", NY), spec("00:01:00", NY, mmsi="366999999"))
        rows[1] = {**rows[1], "source_sha256": "d" * 64}
        with self.assertRaisesRegex(ValueError, "source_sha256"):
            self.run_spark(rows, 2)

    def test_duplicate_row_keys_fail_closed(self):
        rows = base.positions(spec("00:00:00", NY), spec("00:01:00", NY, mmsi="366999999"))
        rows[1] = {**rows[1], "source_row_key": rows[0]["source_row_key"]}
        with self.assertRaisesRegex(ValueError, "source_row_key"):
            self.run_spark(rows, 2)

    def test_contract_violations_inside_a_partition_fail_the_job(self):
        rows = base.positions(spec("00:00:00", NY))
        bad = {**rows[0], "source_date": "2024-99-99", "source_file": "ais-2024-99-99.csv.zst"}
        with self.assertRaisesRegex(Exception, "source_date"):
            self.run_spark([bad], 1)

    def test_per_vessel_bound_fails_without_partial_result(self):
        rows = base.positions(*(spec(f"00:0{i}:00", NY) for i in range(5)))
        df = self.ies.positions_frame(self.spark, rows, max_rows=100_000)
        with self.assertRaisesRegex(Exception, "max_records_per_mmsi=3"):
            self.ies.check_identity_evidence_spark(df, base.params(), max_records_per_mmsi=3)


if __name__ == "__main__":
    unittest.main()
