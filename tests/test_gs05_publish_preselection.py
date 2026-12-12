"""Pre-selection silver verifier: malformed data must never move selected.json."""
import importlib.util
from pathlib import Path
import shutil
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "gs05_publish_silver_day.py"
spec = importlib.util.spec_from_file_location("gs05_publish_silver_day", SCRIPT)
assert spec and spec.loader
pub = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pub)

SNAP = "a" * 64
SOURCE_SHA = "b" * 64
DAY = "2024-01-02"


class ManifestChecksumTests(unittest.TestCase):
    def test_null_hdfs_checksum_is_rejected(self):
        class PathValue:
            def toString(self):
                return "hdfs://namenode/lake/positions/part-0.parquet"
        class Status:
            def getPath(self):
                return PathValue()
            def getLen(self):
                return 17
        class Listing:
            def __init__(self):
                self.remaining = 1
            def hasNext(self):
                return self.remaining > 0
            def next(self):
                self.remaining -= 1
                return Status()
        class Fs:
            def listFiles(self, _path, _recursive):
                return Listing()
            def getFileChecksum(self, _path):
                return None
        with self.assertRaisesRegex(ValueError, "checksum"):
            pub.manifest_digest(Fs(), lambda uri: uri, "hdfs://namenode/lake")


@unittest.skipUnless(importlib.util.find_spec("pyspark") and shutil.which("java"), "Spark unavailable")
class VerifiedSilverTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[1]").appName("gs05-preselect-test")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def make_generation(self, root, *, bad_snapshot=False, wrong_heard_schema=False):
        from datetime import datetime
        from pyspark.sql import types as T
        cols = [("date", T.StringType()), ("source_date", T.StringType()),
                ("source_file", T.StringType()), ("source_sha256", T.StringType()),
                ("source_row_key", T.StringType()), ("source_snapshot", T.StringType()),
                ("schema_version", T.StringType()), ("mmsi", T.StringType()),
                ("event_time_utc", T.TimestampType()), ("longitude", T.DoubleType()),
                ("latitude", T.DoubleType())]
        tail = [("qc_flags", T.ArrayType(T.StringType())),
                ("same_time_conflict", T.BooleanType()), ("duplicate_multiplicity", T.LongType())]
        common = [DAY, DAY, f"ais-{DAY}.csv.zst", SOURCE_SHA, "key", "c"*64 if bad_snapshot else SNAP,
                  "silver-1", "367000001", datetime(2024, 1, 2, 0, 0), -73.8, 40.5]
        pos_schema = T.StructType([T.StructField(n, typ) for n, typ in cols +
                                   [("sog_knots", T.DoubleType())] + tail])
        heard_schema = T.StructType([T.StructField(n, typ) for n, typ in cols +
                                     ([("sog_knots", T.DoubleType())] if wrong_heard_schema else
                                      [("has_valid_position", T.BooleanType())]) + tail])
        self.spark.createDataFrame([tuple(common + [1.0, [], False, 1])], pos_schema).write.parquet(str(root/"positions"))
        self.spark.createDataFrame([tuple(common + [1.0 if wrong_heard_schema else True, [], False, 1])],
                                   heard_schema).write.parquet(str(root/"heard_at"))

    def verify(self, root, snapshot=SNAP):
        return pub.verify_generation_tables(self.spark, str(root), source_snapshot=snapshot,
                                            source_sha256=SOURCE_SHA, source_date=DAY, expected_rows=1)

    def test_valid_tables_are_verified_before_selection(self):
        with tempfile.TemporaryDirectory(dir=str(Path.home() / ".hermes/cache/scratch")) as d:
            self.make_generation(Path(d))
            result = self.verify(Path(d))
            self.assertEqual(result["positions_rows"], 1)
            self.assertEqual(result["heard_at_rows"], 1)
            self.assertTrue(result["heard_at_schema_ok"])

    def test_wrong_heard_schema_fails_before_selection(self):
        with tempfile.TemporaryDirectory(dir=str(Path.home() / ".hermes/cache/scratch")) as d:
            self.make_generation(Path(d), wrong_heard_schema=True)
            with self.assertRaisesRegex(ValueError, "heard_at.*schema"):
                self.verify(Path(d))

    def test_declared_snapshot_must_match_both_tables(self):
        with tempfile.TemporaryDirectory(dir=str(Path.home() / ".hermes/cache/scratch")) as d:
            self.make_generation(Path(d), bad_snapshot=True)
            with self.assertRaisesRegex(ValueError, "snapshot"):
                self.verify(Path(d))

    def test_declared_source_digest_must_match_both_tables(self):
        with tempfile.TemporaryDirectory(dir=str(Path.home() / ".hermes/cache/scratch")) as d:
            self.make_generation(Path(d))
            with self.assertRaisesRegex(ValueError, "digest"):
                pub.verify_generation_tables(self.spark, d, source_snapshot=SNAP,
                    source_sha256="c" * 64, source_date=DAY, expected_rows=1)

    def test_declared_source_day_must_match_both_tables(self):
        with tempfile.TemporaryDirectory(dir=str(Path.home() / ".hermes/cache/scratch")) as d:
            self.make_generation(Path(d))
            with self.assertRaisesRegex(ValueError, "date"):
                pub.verify_generation_tables(self.spark, d, source_snapshot=SNAP,
                    source_sha256=SOURCE_SHA, source_date="2024-01-03", expected_rows=1)

    def test_publish_cannot_select_a_mismatched_source_snapshot(self):
        from ghost_ships.lake.hdfs_publication import publish_hdfs_snapshot
        from tests.test_lake_hdfs_publication import LocalAtomicNamespace
        root = "hdfs://namenode:8020/user/test/lake"
        with tempfile.TemporaryDirectory(dir=str(Path.home() / ".hermes/cache/scratch")) as d:
            fs = LocalAtomicNamespace(Path(d))
            fs.path(root + "/staging").mkdir(parents=True)
            staged = root + "/staging/day-one"
            self.make_generation(fs.path(staged))
            verify = pub.make_generation_verifier(
                self.spark, fs, lambda uri: ("f" * 64, 2),
                source_snapshot="f" * 64, source_sha256=SOURCE_SHA,
                source_date=DAY, expected_rows=1,
                table_root=lambda uri: str(fs.path(uri)))
            with self.assertRaisesRegex(ValueError, "snapshot"):
                publish_hdfs_snapshot(fs, staged, root, "day-one",
                                      source_snapshot="f" * 64, verify_generation=verify)
            self.assertFalse(fs.exists(root + "/selected.json"))
            self.assertTrue(fs.exists(staged))

    def test_wrong_count_fails_before_selection(self):
        with tempfile.TemporaryDirectory(dir=str(Path.home() / ".hermes/cache/scratch")) as d:
            self.make_generation(Path(d))
            with self.assertRaisesRegex(ValueError, "count"):
                pub.verify_generation_tables(self.spark, d, source_snapshot=SNAP,
                                             source_sha256=SOURCE_SHA, source_date=DAY,
                                             expected_rows=2)


if __name__ == "__main__":
    unittest.main()
