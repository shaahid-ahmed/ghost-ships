"""GS-08 Spark reader for a persisted GS-05 silver/positions day (hosted spark-parity job).

Synthetic positions only. Skipped when the pinned optional PySpark is unavailable.
"""
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.detectors import identity_evidence as ie  # noqa: E402

DAY = "2024-01-02"
SHA = "a" * 64
SNAP = "b" * 64
PARAMS = ie.IdentityParams(review_max_knots=50.0, clock_tolerance_s=1.0, clone_window_s=600.0,
                           clone_min_sep_m=50_000.0, clone_min_track_fixes=3,
                           clone_min_alternations=2, episode_max_gap_s=600.0)


def pos(n, stamp, lat=40.5, lon=-74.0, sog=0.2, mmsi="367000001", conflict=False, day=DAY,
        snapshot=SNAP, micros=0):
    return {"date": day, "source_date": day, "source_file": f"ais-{day}.csv.zst",
            "source_sha256": SHA, "source_row_key": hashlib.sha256(f"{SHA}:{n}".encode()).hexdigest(),
            "source_snapshot": snapshot, "schema_version": "noaa-ais-2024-snake-case-v1",
            "mmsi": mmsi,
            "event_time_utc": datetime.fromisoformat(f"{day}T{stamp}+00:00").replace(microsecond=micros),
            "longitude": lon, "latitude": lat, "sog_knots": sog, "qc_flags": [],
            "same_time_conflict": conflict, "duplicate_multiplicity": 1}


def as_contract_dict(row):
    """The same row as the in-memory contract expects it (canonical ISO string time)."""
    return dict(row, event_time_utc=row["event_time_utc"].strftime("%Y-%m-%dT%H:%M:%SZ"))


class IdentityEvidenceSilverTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            from pyspark.sql import SparkSession
            from pyspark.sql import types as T
        except ImportError:
            raise unittest.SkipTest("pinned optional pyspark unavailable")
        from ghost_ships.detectors import close_pairs_silver as cps
        from ghost_ships.detectors import identity_evidence_silver as ies
        from ghost_ships.detectors import identity_evidence_spark as iesp
        cls.cps, cls.ies, cls.iesp = cps, ies, iesp
        cls.spark = (SparkSession.builder.master("local[2]").appName("gs08-silver-fixture")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.schema = T.StructType([
            T.StructField(n, {"string": T.StringType(), "timestamp": T.TimestampType(),
                              "double": T.DoubleType(), "array<string>": T.ArrayType(T.StringType()),
                              "boolean": T.BooleanType(), "bigint": T.LongType()}[t])
            for n, t in cps.POSITIONS_SCHEMA])

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def frame(self, rows):
        return self.spark.createDataFrame(rows, self.schema)

    def select(self, rows, **kw):
        args = dict(source_date=DAY, max_rows=1000)
        args.update(kw)
        return self.ies.select_positions_day(self.frame(rows) if isinstance(rows, list) else rows,
                                             **args)

    def test_schema_matches_what_gs05_persists(self):
        try:
            from ghost_ships.lake.silver_day import _SCHEMA
        except ImportError as exc:
            self.skipTest(f"silver_day unavailable: {exc}")
        self.assertEqual(self.cps.POSITIONS_SCHEMA, _SCHEMA["positions"])

    def test_schema_drift_fails_closed(self):
        df = self.frame([pos(1, "01:00:00")])
        with self.assertRaisesRegex(ValueError, "schema"):
            self.select(df.drop("qc_flags"))
        with self.assertRaisesRegex(ValueError, "schema"):
            self.select(df.withColumn("sog_knots", df["sog_knots"].cast("string")))

    def test_requires_a_utc_session(self):
        self.spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        try:
            with self.assertRaisesRegex(ValueError, "session timezone must be UTC"):
                self.select([pos(1, "12:00:00")])
        finally:
            self.spark.conf.set("spark.sql.session.timeZone", "UTC")

    def test_times_are_utc_even_when_the_host_timezone_is_not(self):
        import os
        old = os.environ.get("TZ")
        os.environ["TZ"] = "America/Los_Angeles"
        time.tzset()
        try:
            rows = [pos(1, "00:30:00"), pos(2, "23:59:59")]
            df, _ = self.select(rows)
            got = sorted(r["event_time_utc"] for r in df.collect())
            self.assertEqual(got, [f"{DAY}T00:30:00Z", f"{DAY}T23:59:59Z"])
        finally:
            if old is None:
                os.environ.pop("TZ", None)
            else:
                os.environ["TZ"] = old
            time.tzset()

    def test_sub_second_wrong_day_and_mixed_snapshots_fail_closed(self):
        with self.assertRaisesRegex(ValueError, "whole UTC seconds"):
            self.select([pos(1, "01:00:00", micros=500000)])
        with self.assertRaisesRegex(ValueError, "source_date"):
            self.select([pos(1, "01:00:00", day="2024-01-03")])
        with self.assertRaisesRegex(ValueError, "snapshot"):
            self.select([pos(1, "01:00:00"), pos(2, "01:01:00", snapshot="c" * 64)])

    def test_selection_over_the_cap_returns_nothing(self):
        with self.assertRaisesRegex(ValueError, "max_rows"):
            self.select([pos(1, "01:00:00"), pos(2, "01:01:00")], max_rows=1)

    def test_no_box_or_speed_filter_keeps_every_valid_row(self):
        rows = [pos(1, "01:00:00", lat=89.9, lon=179.9, sog=500.0),
                pos(2, "01:00:01", lat=-89.9, lon=-179.9, sog=None)]
        df, counts = self.select(rows)
        self.assertEqual(counts, {"input_rows": 2, "source_snapshot": SNAP})
        self.assertEqual(df.count(), 2)

    def test_end_to_end_equals_the_in_memory_path(self):
        rows, n = [], 0
        for i in range(0, 301, 5):  # two vessels; a duplicate, a conflict and a late unknown speed
            for mmsi, lat in (("367000001", 40.5), ("367000002", 40.50135)):
                n += 1
                rows.append(pos(n, f"{1 + i // 60:02d}:{i % 60:02d}:00", lat=lat, mmsi=mmsi,
                                sog=None if (mmsi, i) == ("367000002", 250) else 0.3))
        n += 1
        rows.append(dict(rows[0], source_row_key=hashlib.sha256(f"{SHA}:{n}".encode()).hexdigest()))
        df, counts = self.select(rows)
        self.assertEqual(counts["input_rows"], len(rows))
        got = self.iesp.check_identity_evidence_spark(df, PARAMS, max_records_per_mmsi=10_000)
        ref_rows = [as_contract_dict(r) for r in rows]
        ref = ie.check_identity_evidence(ref_rows, PARAMS, max_records=10_000)
        for key in self.iesp._LISTS:
            self.assertEqual(got[key], ref[key])
        self.assertEqual(got["counts"], ref["counts"])

    def test_driver_writes_identifier_free_receipt_and_private_events(self):
        sys.path.insert(0, str(ROOT / "scripts"))
        import gs08_silver_day as drv
        rows, n = [], 0
        for minute in range(0, 12):
            n += 1
            rows.append(pos(n, f"00:{minute:02d}:00", mmsi="367000001"))
        n += 1  # an exact duplicate so the run produces at least one evidence record
        rows.append(dict(rows[0], source_row_key=hashlib.sha256(f"{SHA}:{n}".encode()).hexdigest()))
        with tempfile.TemporaryDirectory() as d:
            src = Path(d) / "positions"
            self.frame(rows).write.parquet(str(src))
            receipt, events = Path(d) / "receipt.json", Path(d) / "events.jsonl"
            args = ["--positions", str(src), "--source-date", DAY,
                    "--receipt", str(receipt), "--events", str(events)]
            self.assertEqual(drv.main(args), 0)
            r = json.loads(receipt.read_text())
            self.assertEqual(r["status"], "gs08_silver_day_ok_pair_with_yarn_status")
            self.assertEqual(r["selection"]["input_rows"], len(rows))
            self.assertNotIn("367000001", receipt.read_text())
            self.assertIn("367000001", events.read_text())
            before = events.read_bytes()
            self.assertNotEqual(drv.main(args), 0)  # no clobber
            self.assertEqual(events.read_bytes(), before)

    def test_driver_fails_closed_without_writing_on_repeated_row_keys(self):
        sys.path.insert(0, str(ROOT / "scripts"))
        import gs08_silver_day as drv
        rows = [pos(1, "00:00:00"), pos(2, "00:01:00")]
        rows[1] = dict(rows[1], source_row_key=rows[0]["source_row_key"])
        with tempfile.TemporaryDirectory() as d:
            src = Path(d) / "positions"
            self.frame(rows).write.parquet(str(src))
            receipt, events = Path(d) / "receipt.json", Path(d) / "events.jsonl"
            rc = drv.main(["--positions", str(src), "--source-date", DAY,
                           "--receipt", str(receipt), "--events", str(events)])
            self.assertEqual(rc, 1)
            self.assertFalse(receipt.exists())
            self.assertFalse(events.exists())

    def test_driver_refuses_before_running_if_either_output_exists(self):
        sys.path.insert(0, str(ROOT / "scripts"))
        import gs08_silver_day as drv
        with tempfile.TemporaryDirectory() as d:
            src = Path(d) / "positions"
            self.frame([pos(1, "01:00:00")]).write.parquet(str(src))
            receipt, events = Path(d) / "receipt.json", Path(d) / "events.jsonl"
            receipt.write_text("{}")
            rc = drv.main(["--positions", str(src), "--source-date", DAY,
                           "--receipt", str(receipt), "--events", str(events)])
            self.assertNotEqual(rc, 0)
            self.assertFalse(events.exists())
            self.assertEqual(receipt.read_text(), "{}")

    def test_driver_fails_nonzero_without_writing_on_a_bad_day(self):
        sys.path.insert(0, str(ROOT / "scripts"))
        import gs08_silver_day as drv
        with tempfile.TemporaryDirectory() as d:
            src = Path(d) / "positions"
            self.frame([pos(1, "01:00:00", day="2024-01-03")]).write.parquet(str(src))
            receipt, events = Path(d) / "receipt.json", Path(d) / "events.jsonl"
            rc = drv.main(["--positions", str(src), "--source-date", DAY,
                           "--receipt", str(receipt), "--events", str(events)])
            self.assertNotEqual(rc, 0)
            self.assertFalse(receipt.exists())
            self.assertFalse(events.exists())


class RunnerScriptTests(unittest.TestCase):
    def test_runner_is_valid_bash_and_never_hardcodes_a_user_path(self):
        script = ROOT / "scripts/run_gs08_silver_yarn.sh"
        self.assertEqual(subprocess.run(["bash", "-n", str(script)]).returncode, 0)
        text = script.read_text()
        self.assertIn('POSITIONS="${POSITIONS:?', text)
        self.assertIn("yarn application -status", text)
        self.assertNotIn("sn4272", text)

    def test_spark_suite_is_wired_into_the_hosted_spark_job(self):
        make = (ROOT / "Makefile").read_text()
        spark_target = make.split("test-spark:", 1)[1].split("\n\n", 1)[0]
        self.assertIn("tests.test_identity_evidence_silver", spark_target)


if __name__ == "__main__":
    unittest.main()
