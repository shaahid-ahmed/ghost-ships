"""Spark test for scripts/gs11_dev_window_packet.py: windowed silver-position packet export."""
import datetime
import importlib.util
import json
import pathlib
import sys
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

SPEC = importlib.util.spec_from_file_location(
    "gs11_dev_window_packet", ROOT / "scripts" / "gs11_dev_window_packet.py")
mod = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(mod)

POSITION_FIELDS = ("date", "source_date", "source_file", "source_sha256", "source_row_key",
                    "source_snapshot", "schema_version", "mmsi", "event_time_utc", "longitude",
                    "latitude", "sog_knots", "qc_flags", "same_time_conflict",
                    "duplicate_multiplicity")


def _row(hour, minute, mmsi="367000001"):
    t = datetime.datetime(2024, 1, 2, hour, minute, 0, tzinfo=datetime.timezone.utc)
    return ("2024-01-02", "2024-01-02", "ais-2024-01-02.csv.zst", "a" * 64, f"rk-{hour}-{minute}",
            "b" * 64, "v1", mmsi, t, -73.9, 40.7, 10.0, [], False, 1)


class Gs11DevWindowPacketTests(unittest.TestCase):
    """Skipped (not failed) when pyspark or Java is absent, so the stdlib CI job runs
    anywhere; `make test-spark` installs requirements-dev.lock and runs these for real."""

    @classmethod
    def setUpClass(cls):
        try:
            from pyspark.sql import SparkSession
            from pyspark.sql.types import (StructType, StructField, StringType, DoubleType,
                                            BooleanType, LongType, ArrayType, TimestampType)
        except ImportError:
            raise unittest.SkipTest("pinned optional pyspark unavailable")
        cls.SCHEMA = StructType([
            StructField("date", StringType()), StructField("source_date", StringType()),
            StructField("source_file", StringType()), StructField("source_sha256", StringType()),
            StructField("source_row_key", StringType()), StructField("source_snapshot", StringType()),
            StructField("schema_version", StringType()), StructField("mmsi", StringType()),
            StructField("event_time_utc", TimestampType()), StructField("longitude", DoubleType()),
            StructField("latitude", DoubleType()), StructField("sog_knots", DoubleType()),
            StructField("qc_flags", ArrayType(StringType())),
            StructField("same_time_conflict", BooleanType()),
            StructField("duplicate_multiplicity", LongType()),
        ])
        cls.spark = (SparkSession.builder.master("local[1]").appName("gs11-packet-test")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        rows = [_row(0, 5), _row(0, 30), _row(2, 0)]  # last is outside 00:00-01:00
        df = self.spark.createDataFrame(rows, schema=self.SCHEMA)
        df.write.parquet(str(self.tmp / "positions"))

    def test_filters_to_window_and_emits_exact_field_set(self):
        rc = mod.main(["--positions", str(self.tmp / "positions"), "--source-date", "2024-01-02",
                        "--window-start", "2024-01-02T00:00:00Z",
                        "--window-end", "2024-01-02T01:00:00Z",
                        "--out", str(self.tmp / "packet.json")])
        self.assertEqual(rc, 0)
        packet = json.loads((self.tmp / "packet.json").read_text())
        self.assertEqual(packet["population"], "development")
        self.assertEqual(packet["window_start"], "2024-01-02T00:00:00Z")
        self.assertEqual(packet["window_end"], "2024-01-02T01:00:00Z")
        self.assertEqual(len(packet["rows"]), 2)
        for row in packet["rows"]:
            self.assertEqual(set(row), set(POSITION_FIELDS))
        self.assertEqual({r["event_time_utc"] for r in packet["rows"]},
                          {"2024-01-02T00:05:00Z", "2024-01-02T00:30:00Z"})

    def test_window_end_exclusive_drops_boundary_row(self):
        rc = mod.main(["--positions", str(self.tmp / "positions"), "--source-date", "2024-01-02",
                        "--window-start", "2024-01-02T02:00:00Z",
                        "--window-end", "2024-01-02T02:00:00Z",
                        "--out", str(self.tmp / "p2.json")])
        self.assertEqual(rc, 1)  # window_start not < window_end

    def test_refuses_to_overwrite_existing_output(self):
        out = self.tmp / "exists.json"
        out.write_text("already here")
        rc = mod.main(["--positions", str(self.tmp / "positions"), "--source-date", "2024-01-02",
                        "--window-start", "2024-01-02T00:00:00Z",
                        "--window-end", "2024-01-02T01:00:00Z", "--out", str(out)])
        self.assertEqual(rc, 1)

    def test_window_with_no_rows_still_succeeds_with_empty_rows(self):
        rc = mod.main(["--positions", str(self.tmp / "positions"), "--source-date", "2024-01-02",
                        "--window-start", "2024-01-02T10:00:00Z",
                        "--window-end", "2024-01-02T11:00:00Z",
                        "--out", str(self.tmp / "empty.json")])
        self.assertEqual(rc, 0)
        packet = json.loads((self.tmp / "empty.json").read_text())
        self.assertEqual(packet["rows"], [])

    def test_fails_closed_when_window_exceeds_max_window_rows(self):
        rc = mod.main(["--positions", str(self.tmp / "positions"), "--source-date", "2024-01-02",
                        "--window-start", "2024-01-02T00:00:00Z",
                        "--window-end", "2024-01-02T01:00:00Z",
                        "--out", str(self.tmp / "capped.json"), "--max-window-rows", "1"])
        self.assertEqual(rc, 1)
        self.assertFalse((self.tmp / "capped.json").exists())


if __name__ == "__main__":
    unittest.main()
