"""Bounded local Spark silver DataFrame parity; no lake publication."""
from datetime import datetime, timezone
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.ingest.validation import HEADER, SCHEMA_VERSION, classify
from ghost_ships.lake.bronze import adapt_row
from ghost_ships.lake.views import project_evidence

DAY = "2024-01-02"
SHA = "a" * 64
SNAPSHOT = "b" * 64
FILE = f"ais-{DAY}.csv.zst"


def evidence(lon="-74", lat="40", sog="", stamp="00:00:00", ordinal=1, **raw_changes):
    raw: dict[str, str] = {name: "" for name in HEADER}
    raw.update(mmsi="123456789", base_date_time=f"{DAY} {stamp}", longitude=lon,
               latitude=lat, sog=sog, transceiver="A")
    raw.update(raw_changes)
    record = adapt_row([raw[k] for k in HEADER], source_date=DAY,
                       source_sha256=SHA, ordinal=ordinal)
    assert record["disposition"] == "bronze"
    return record


def typed(record):
    raw = record["raw"]
    return dict(source_date=DAY, source_file=FILE, source_sha256=SHA,
                source_snapshot=SNAPSHOT, source_row_key=record["source_row_key"],
                source_ordinal=record["source_ordinal"], schema_version=SCHEMA_VERSION,
                disposition="bronze", mmsi=raw["mmsi"],
                event_time_utc=datetime.fromisoformat(
                    record["heard_at"].replace("Z", "+00:00")),
                has_valid_position=record["position"] is not None,
                qc_flags=record["qc_flags"],
                parsed_longitude=float(raw["longitude"])
                if classify("longitude", raw["longitude"]) == "valid" else None,
                parsed_latitude=float(raw["latitude"])
                if classify("latitude", raw["latitude"]) == "valid" else None,
                parsed_sog=float(raw["sog"]) if raw["sog"] not in ("", "102.3") else None,
                **{"raw_" + name: raw[name] for name in HEADER})


class SilverSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            from pyspark.sql import SparkSession
        except ImportError:
            raise unittest.SkipTest("pinned optional pyspark unavailable")
        cls.spark = (SparkSession.builder.master("local[2]").appName("gs05-silver-fixture")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.session.timeZone", "UTC")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        if hasattr(cls, "spark"):
            cls.spark.stop()

    def frame(self, records):
        from pyspark.sql.types import (ArrayType, BooleanType, DoubleType, LongType,
                                       StringType, StructField, StructType, TimestampType)
        text = ("source_date", "source_file", "source_sha256", "source_snapshot",
                "source_row_key", "schema_version", "disposition", "mmsi")
        fields = [StructField(name, StringType()) for name in text]
        fields += [StructField("source_ordinal", LongType()),
                   StructField("event_time_utc", TimestampType()),
                   StructField("has_valid_position", BooleanType()),
                   StructField("qc_flags", ArrayType(StringType()))]
        fields += [StructField("raw_" + name, StringType()) for name in HEADER]
        fields += [StructField("parsed_" + name, DoubleType())
                   for name in ("longitude", "latitude", "sog")]
        return self.spark.createDataFrame([typed(r) for r in records], StructType(fields)).repartition(3)

    def test_adversarial_global_groups_match_bounded_reference_without_losing_receipts(self):
        from ghost_ships.lake.silver_spark import project_silver_day
        records = [evidence(ordinal=1), evidence(ordinal=2),
                   evidence(lon="-73", sog="102.3", ordinal=3),
                   evidence(lon="181", ordinal=4),
                   evidence(lon="-74.0", sog="0", ordinal=5),
                   evidence(lon="-72", stamp="00:01:00", ordinal=6)]
        expected = project_evidence(records, source_date=DAY, source_sha256=SHA,
                                    source_file=FILE, source_snapshot=SNAPSHOT, max_records=6)
        result = project_silver_day(self.frame(records), source_date=DAY,
                                    source_sha256=SHA, source_snapshot=SNAPSHOT,
                                    max_records=6)
        for branch in ("heard_at", "positions"):
            actual = {r["source_row_key"]: r.asDict(recursive=True)
                      for r in result[branch].collect()}
            wanted = {r["source_row_key"]: r for r in expected[branch]}
            self.assertEqual(set(actual), set(wanted))
            self.assertEqual(set(result[branch].columns), set(next(iter(wanted.values()))))
            for key, projected in actual.items():
                projected["event_time_utc"] = projected["event_time_utc"].astimezone(
                    timezone.utc).isoformat().replace("+00:00", "Z")
                self.assertEqual(projected, wanted[key])
        self.assertEqual(result["heard_at"].count(), 6)
        self.assertEqual(result["positions"].count(), 5)

    def test_wrong_provenance_and_duplicate_keys_fail_closed(self):
        from ghost_ships.lake.silver_spark import project_silver_day
        records = [evidence(ordinal=1)]
        base = self.frame(records)
        from pyspark.sql import functions as F
        for frame in (base.withColumn("source_snapshot", F.lit("c" * 64)),
                      base.withColumn("source_row_key", F.lit("d" * 64)),
                      base.withColumn("source_date", F.lit("2024-01-03")),
                      base.unionByName(base)):
            with self.subTest(case=frame.count()), self.assertRaises(ValueError):
                project_silver_day(frame, source_date=DAY, source_sha256=SHA,
                                   source_snapshot=SNAPSHOT, max_records=6)

    def test_bounded_limit_rejects_entire_day_without_partial_result(self):
        from ghost_ships.lake.silver_spark import project_silver_day
        with self.assertRaises(ValueError):
            project_silver_day(self.frame([evidence(ordinal=1), evidence(ordinal=2)]),
                               source_date=DAY, source_sha256=SHA,
                               source_snapshot=SNAPSHOT, max_records=1)

    def test_subsecond_timestamp_tamper_fails_closed(self):
        from ghost_ships.lake.silver_spark import project_silver_day
        from pyspark.sql import functions as F
        tampered = self.frame([evidence()]).withColumn(
            "event_time_utc", F.expr("event_time_utc + INTERVAL 500 MILLISECONDS"))
        with self.assertRaises(ValueError):
            project_silver_day(tampered, source_date=DAY, source_sha256=SHA,
                               source_snapshot=SNAPSHOT, max_records=1)


if __name__ == "__main__":
    unittest.main()
