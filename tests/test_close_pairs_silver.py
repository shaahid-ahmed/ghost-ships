"""GS-07 Spark reader for a persisted GS-05 silver/positions day (hosted spark-parity job).

Synthetic positions only. Skipped when the pinned optional PySpark is unavailable.
"""
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.detectors import close_pairs as cp  # noqa: E402
from ghost_ships.detectors import close_pairs_day as cpd  # noqa: E402
from ghost_ships.detectors import q1_pilot as q1  # noqa: E402

P = cp.ClosePairParams.from_config(q1.load_thresholds(ROOT / "configs/config.yaml"))
DAY = "2024-01-02"
DAY0 = 1704153600
SHA = "a" * 64
SNAP = "b" * 64
REGION = q1.Region("ny_bight", **q1.REGIONS["ny_bight"], margin_km=0)
BOX = cpd.selection_box(REGION, P)


def pos(n, stamp, lat=40.5, lon=-74.0, sog=0.2, mmsi="367000001", conflict=False, day=DAY,
        snapshot=SNAP, micros=0):
    return {"date": day, "source_date": day, "source_file": f"ais-{day}.csv.zst",
            "source_sha256": SHA, "source_row_key": hashlib.sha256(f"{SHA}:{n}".encode()).hexdigest(),
            "source_snapshot": snapshot, "schema_version": "noaa-ais-2024-snake-case-v1",
            "mmsi": mmsi,
            "event_time_utc": datetime.fromisoformat(f"{DAY}T{stamp}+00:00").replace(microsecond=micros),
            "longitude": lon, "latitude": lat, "sog_knots": sog, "qc_flags": [],
            "same_time_conflict": conflict, "duplicate_multiplicity": 1}


def as_contract_dict(row):
    """The same row as the in-memory contract emits it (canonical ISO string time)."""
    return dict(row, event_time_utc=row["event_time_utc"].strftime("%Y-%m-%dT%H:%M:%SZ"))


class ClosePairsSilverTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            from pyspark.sql import SparkSession
            from pyspark.sql import types as T
        except ImportError:
            raise unittest.SkipTest("pinned optional pyspark unavailable")
        from ghost_ships.detectors import close_pairs_silver as cps
        cls.cps = cps
        cls.spark = (SparkSession.builder.master("local[2]").appName("gs07-silver-fixture")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.schema = T.StructType([
            T.StructField(n, {"string": T.StringType(), "timestamp": T.TimestampType(),
                              "double": T.DoubleType(), "array<string>": T.ArrayType(T.StringType()),
                              "boolean": T.BooleanType(), "bigint": T.LongType()}[t])
            for n, t in cps.POSITIONS_SCHEMA])

    def frame(self, rows):
        return self.spark.createDataFrame(rows, self.schema)

    def select(self, rows, **kw):
        args = dict(source_date=DAY, box=BOX, max_knots=P.max_knots, max_rows=1000)
        args.update(kw)
        return self.cps.select_fixes(self.frame(rows) if isinstance(rows, list) else rows, **args)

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
            # Midday: the local date matches, so only the session check can catch shifted times.
            with self.assertRaisesRegex(ValueError, "session timezone must be UTC"):
                self.select([pos(1, "12:00:00")])
        finally:
            self.spark.conf.set("spark.sql.session.timeZone", "UTC")

    def test_times_are_utc_even_when_the_host_timezone_is_not(self):
        old = os.environ.get("TZ")
        os.environ["TZ"] = "America/Los_Angeles"
        time.tzset()
        try:
            rows = [pos(1, "00:30:00"), pos(2, "23:59:59")]
            fixes, _ = self.select(rows)
            self.assertEqual([f.t for f in fixes], [DAY0 + 1800, DAY0 + 86399])
            # Control: collecting the TimestampType itself goes through the host timezone.
            naive = self.frame(rows).select("event_time_utc").collect()[0][0]
            self.assertNotEqual(naive.strftime("%H:%M"), "00:30")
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

    def test_box_and_speed_filter_keep_unknown_speed(self):
        rows = [pos(1, "01:00:00", sog=None), pos(2, "01:00:00", sog=0.5),
                pos(3, "01:00:00", sog=P.max_knots), pos(4, "01:00:00", sog=5.0),
                pos(5, "01:00:00", sog=-1.0), pos(6, "01:00:00", lat=41.5),
                pos(7, "01:00:00", lat=REGION.north + 0.002)]  # inside the radius margin
        fixes, counts = self.select(rows)
        kept = {f.row_id for f in fixes}
        want = {rows[i]["source_row_key"] for i in (0, 1, 2, 6)}
        self.assertEqual(kept, want)
        self.assertEqual(counts, {"input_rows": 7, "in_box": 6, "selected": 4, "sog_ineligible": 2,
                                  "source_snapshot": SNAP})
        self.assertIsNone(next(f for f in fixes if f.row_id == rows[0]["source_row_key"]).sog)

    def test_selection_over_the_cap_returns_nothing(self):
        with self.assertRaisesRegex(ValueError, "max_rows"):
            self.select([pos(1, "01:00:00"), pos(2, "01:01:00")], max_rows=1)

    def test_count_and_collect_disagreeing_fails_closed(self):
        df = self.frame([pos(1, "01:00:00"), pos(2, "01:01:00")])

        class Shifted:  # the input changes between the counting scan and the collect
            def __getattr__(self, name):
                return getattr(df, name)

            def agg(self, *cols):
                row = df.agg(*cols).first().asDict()
                row["selected"] += 1
                return type("A", (), {"first": lambda _self: row})()

        with self.assertRaisesRegex(ValueError, "input changed"):
            self.select(Shifted())

    def test_contract_check_still_applies_to_collected_rows(self):
        with self.assertRaisesRegex(ValueError, "mmsi"):
            self.select([pos(1, "01:00:00", mmsi="12345")])

    def test_end_to_end_equals_the_in_memory_path(self):
        rows, n = [], 0
        for i in range(0, 301, 5):  # two vessels ~150 m apart for 5 h; late unknown speed + conflict
            for mmsi, lat in (("367000001", 40.5), ("367000002", 40.50135)):
                n += 1
                rows.append(pos(n, f"{1 + i // 60:02d}:{i % 60:02d}:00", lat=lat, mmsi=mmsi,
                                sog=None if (mmsi, i) == ("367000002", 250) else 0.3,
                                conflict=(i == 280)))
        fixes, counts = self.select(rows)
        self.assertEqual(counts["selected"], len(rows))
        ref = sorted((cp.fix_from_position(as_contract_dict(r)) for r in rows),
                     key=lambda f: (f.t, f.row_id))
        self.assertEqual(fixes, ref)
        got = cpd.run_day(fixes, P, DAY0, window_s=3600)["segments"]
        self.assertEqual(got, cpd.run_day(ref, P, DAY0, window_s=3600)["segments"])
        self.assertIn("candidate", {s.status for s in got})
        self.assertIn("unknown", {s.status for s in got})


    def two_vessels(self):
        rows, n = [], 0
        for i in range(0, 181, 5):
            for mmsi, lat in (("367000001", 40.5), ("367000002", 40.50135)):
                n += 1
                rows.append(pos(n, f"{1 + i // 60:02d}:{i % 60:02d}:00", lat=lat, mmsi=mmsi))
        return rows

    def test_driver_writes_identifier_free_receipt_and_private_events(self):
        sys.path.insert(0, str(ROOT / "scripts"))
        import gs07_silver_day as drv
        with tempfile.TemporaryDirectory() as d:
            src = Path(d) / "positions"
            self.frame(self.two_vessels()).write.parquet(str(src))
            receipt, events = Path(d) / "receipt.json", Path(d) / "events.jsonl"
            args = ["--positions", str(src), "--source-date", DAY, "--region", "ny_bight",
                    "--receipt", str(receipt), "--events", str(events)]
            self.assertEqual(drv.main(args), 0)
            r = json.loads(receipt.read_text())
            # The receipt never self-certifies: it must be paired with a saved YARN status.
            self.assertEqual(r["status"], "gs07_silver_day_ok_pair_with_yarn_status")
            self.assertEqual(r["selection"]["selected"], 74)
            self.assertEqual(r["summary"]["segments_by_status"]["candidate"], 1)
            self.assertTrue(r["parity"]["equal"])
            self.assertGreater(r["parity"]["brute_force_contacts"], 0)
            dp = r["day_parity"]  # whole day: time-sweep oracle vs the segments' contacts
            self.assertTrue(dp["equal"], dp)
            self.assertEqual(dp["scope"], "whole_day")
            self.assertEqual(dp["n_fixes"], r["selection"]["selected"])
            self.assertEqual(dp["oracle_contacts"], dp["segment_contacts"])
            self.assertEqual(dp["oracle_contacts"], r["summary"]["exact_contacts"])
            self.assertGreater(dp["oracle_contacts"], 0)
            self.assertIn("day_parity", r["seconds"])
            self.assertEqual(r["events"]["count"], 1)
            self.assertEqual(r["events"]["sha256"], hashlib.sha256(events.read_bytes()).hexdigest())
            self.assertEqual(r["thresholds"]["encounter_max_meters"], 500)
            self.assertNotIn("367000001", receipt.read_text())      # receipt: no identifiers
            self.assertIn("367000001", events.read_text())          # events: private, with them
            before = events.read_bytes()
            self.assertNotEqual(drv.main(args), 0)                   # no clobber
            self.assertEqual(events.read_bytes(), before)

    def test_driver_exits_nonzero_and_says_so_when_parity_fails(self):
        sys.path.insert(0, str(ROOT / "scripts"))
        import gs07_silver_day as drv
        real = cpd._bucketed
        cpd._bucketed = lambda f, p: set(list(real(f, p))[1:])  # a covering that misses one contact
        try:
            with tempfile.TemporaryDirectory() as d:
                src = Path(d) / "positions"
                self.frame(self.two_vessels()).write.parquet(str(src))
                receipt = Path(d) / "receipt.json"
                rc = drv.main(["--positions", str(src), "--source-date", DAY, "--region", "ny_bight",
                               "--receipt", str(receipt), "--events", str(Path(d) / "e.jsonl")])
                self.assertEqual(rc, 1)
                r = json.loads(receipt.read_text())
                self.assertEqual(r["status"], "gs07_parity_failed")
                self.assertEqual(r["parity"]["missing"], 1)
        finally:
            cpd._bucketed = real

    def test_driver_exits_nonzero_when_whole_day_parity_fails(self):
        sys.path.insert(0, str(ROOT / "scripts"))
        import gs07_silver_day as drv
        real = cpd._sweep

        def drop_one(f, p):
            got, checks = real(f, p)
            return set(sorted(got, key=sorted)[1:]), checks
        cpd._sweep = drop_one  # the day's segments now hold a contact the oracle lacks
        try:
            with tempfile.TemporaryDirectory() as d:
                src = Path(d) / "positions"
                self.frame(self.two_vessels()).write.parquet(str(src))
                receipt = Path(d) / "receipt.json"
                rc = drv.main(["--positions", str(src), "--source-date", DAY, "--region", "ny_bight",
                               "--receipt", str(receipt), "--events", str(Path(d) / "e.jsonl")])
                self.assertEqual(rc, 1)
                r = json.loads(receipt.read_text())
                self.assertEqual(r["status"], "gs07_parity_failed")
                self.assertTrue(r["parity"]["equal"])  # the window check alone would have passed
                self.assertEqual(r["day_parity"]["extra"], 1)
        finally:
            cpd._sweep = real

    def test_driver_fails_closed_without_writing_on_repeated_row_keys(self):
        sys.path.insert(0, str(ROOT / "scripts"))
        import gs07_silver_day as drv
        rows = self.two_vessels()
        rows[1] = dict(rows[1], source_row_key=rows[0]["source_row_key"])  # one key, two rows
        with tempfile.TemporaryDirectory() as d:
            src = Path(d) / "positions"
            self.frame(rows).write.parquet(str(src))
            receipt, events = Path(d) / "receipt.json", Path(d) / "events.jsonl"
            rc = drv.main(["--positions", str(src), "--source-date", DAY, "--region", "ny_bight",
                           "--receipt", str(receipt), "--events", str(events)])
            self.assertEqual(rc, 1)
            self.assertFalse(receipt.exists())
            self.assertFalse(events.exists())

    def run_driver_and_extract(self, d, expect=None):
        sys.path.insert(0, str(ROOT / "scripts"))
        import gs07_display_extract as ext
        import gs07_silver_day as drv
        src = Path(d) / "positions"
        self.frame(self.two_vessels()).write.parquet(str(src))
        receipt, events = Path(d) / "receipt.json", Path(d) / "events.jsonl"
        common = ["--positions", str(src), "--source-date", DAY, "--region", "ny_bight"]
        self.assertEqual(drv.main(common + ["--receipt", str(receipt), "--events", str(events)]), 0)
        want = json.loads(receipt.read_text())["events"]["sha256"]
        out = (Path(d) / "display_receipt.json", Path(d) / "display.jsonl")
        rc = ext.main(common + ["--expect-events-sha256", expect or want, "--code-sha", "test",
                                "--receipt", str(out[0]), "--display", str(out[1])])
        return rc, receipt, events, out

    def test_display_extract_describes_exactly_the_reviewed_segments(self):
        from ghost_ships.ui import close_pair_display as disp
        from ghost_ships.ui import close_pair_snapshot as snap
        with tempfile.TemporaryDirectory() as d:
            rc, receipt, events, (dreceipt, display) = self.run_driver_and_extract(d)
            self.assertEqual(rc, 0)
            r, dr = json.loads(receipt.read_text()), json.loads(dreceipt.read_text())
            self.assertEqual(dr["status"], "gs07_display_ok_pair_with_yarn_status")
            self.assertEqual(dr["events"], {"count": r["events"]["count"], "sha256": r["events"]["sha256"]})
            self.assertEqual(dr["display"]["sha256"], hashlib.sha256(display.read_bytes()).hexdigest())
            self.assertEqual(dr["segments_by_status"], r["summary"]["segments_by_status"])
            self.assertEqual(dr["display"]["separation_points"], r["day_parity"]["segment_contacts"])
            for k in ("source_date", "config_hash", "region"):
                self.assertEqual(dr[k], r[k], k)
            self.assertEqual(dr["source_snapshot"], r["selection"]["source_snapshot"])
            recs = [json.loads(x) for x in display.read_text().splitlines()]
            lines = events.read_text().splitlines()
            self.assertEqual([x["segment_key"] for x in recs],
                             [hashlib.sha256(x.encode()).hexdigest()[:32] for x in lines])
            self.assertIn("367000001", display.read_text())       # private, with identifiers
            self.assertNotIn("367000001", dreceipt.read_text())    # receipt: none
            self.assertEqual(display.stat().st_mode & 0o777, 0o600)
            self.assertEqual(disp.DISPLAY_VERSION, dr["display_version"])
            dr["code_sha"] = r["code_sha"]  # the driver run above records no code sha
            dreceipt.write_text(json.dumps(dr))
            doc = snap.build_snapshot(display, gs07_receipt=receipt, display_receipt=dreceipt,
                                      page_size=500)
            self.assertEqual(doc["data_provenance"], "UNVERIFIED_RUN")  # not the reviewed receipts
            self.assertEqual(doc["manifest"]["segments_by_status"], r["summary"]["segments_by_status"])

    def test_display_extract_refuses_unless_segments_match_the_reviewed_digest(self):
        with tempfile.TemporaryDirectory() as d:
            rc, _, _, (dreceipt, display) = self.run_driver_and_extract(d, expect="0" * 64)
            self.assertEqual(rc, 1)
            self.assertFalse(dreceipt.exists())
            self.assertFalse(display.exists())

    def test_display_extract_refuses_to_overwrite(self):
        sys.path.insert(0, str(ROOT / "scripts"))
        import gs07_display_extract as ext
        with tempfile.TemporaryDirectory() as d:
            display = Path(d) / "display.jsonl"
            display.write_text("keep")
            rc = ext.main(["--positions", str(Path(d) / "none"), "--source-date", DAY,
                           "--region", "ny_bight", "--expect-events-sha256", "0" * 64,
                           "--code-sha", "t", "--receipt", str(Path(d) / "r.json"),
                           "--display", str(display)])
            self.assertEqual(rc, 1)
            self.assertEqual(display.read_text(), "keep")
            self.assertFalse((Path(d) / "r.json").exists())

    def test_driver_refuses_before_running_if_either_output_exists(self):
        # Otherwise a stale receipt would leave a fresh identifier-bearing events file behind.
        sys.path.insert(0, str(ROOT / "scripts"))
        import gs07_silver_day as drv
        with tempfile.TemporaryDirectory() as d:
            src = Path(d) / "positions"
            self.frame(self.two_vessels()).write.parquet(str(src))
            receipt, events = Path(d) / "receipt.json", Path(d) / "events.jsonl"
            receipt.write_text("{}")
            rc = drv.main(["--positions", str(src), "--source-date", DAY, "--region", "ny_bight",
                           "--receipt", str(receipt), "--events", str(events)])
            self.assertNotEqual(rc, 0)
            self.assertFalse(events.exists())
            self.assertEqual(receipt.read_text(), "{}")

    def test_driver_fails_nonzero_without_writing_on_a_bad_day(self):
        sys.path.insert(0, str(ROOT / "scripts"))
        import gs07_silver_day as drv
        with tempfile.TemporaryDirectory() as d:
            src = Path(d) / "positions"
            self.frame([pos(1, "01:00:00", day="2024-01-03")]).write.parquet(str(src))
            receipt, events = Path(d) / "receipt.json", Path(d) / "events.jsonl"
            rc = drv.main(["--positions", str(src), "--source-date", DAY, "--region", "ny_bight",
                           "--receipt", str(receipt), "--events", str(events)])
            self.assertNotEqual(rc, 0)
            self.assertFalse(receipt.exists())
            self.assertFalse(events.exists())


class RunnerScriptTests(unittest.TestCase):
    def test_runner_is_valid_bash_and_never_hardcodes_a_user_path(self):
        script = ROOT / "scripts/run_gs07_silver_yarn.sh"
        self.assertEqual(subprocess.run(["bash", "-n", str(script)]).returncode, 0)
        text = script.read_text()
        self.assertIn('POSITIONS="${POSITIONS:?', text)
        self.assertIn("yarn application -status", text)
        self.assertNotIn("sn4272", text)

    def test_spark_suite_is_wired_into_the_hosted_spark_job(self):
        make = (ROOT / "Makefile").read_text()
        spark_target = make.split("test-spark:", 1)[1].split("\n\n", 1)[0]
        self.assertIn("tests.test_close_pairs_silver", spark_target)


if __name__ == "__main__":
    unittest.main()
