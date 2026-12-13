"""Local, archive-bound persisted silver day; never an HDFS/publication test."""
import csv
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.ingest.download import BASE_URL, file_name, sha256_of
from ghost_ships.ingest.validation import HEADER, validate_file

DAY = "2024-01-02"


class LocalSilverDayTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            import pyspark  # noqa: F401
            import pyarrow  # noqa: F401
        except ImportError:
            raise unittest.SkipTest("optional local Spark/PyArrow profile is unavailable")
        from pyspark.sql import SparkSession
        os.environ["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + os.environ.get("PYTHONPATH", "")
        cls.spark = (SparkSession.builder.master("local[2]").appName("silver-day-tests")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.raw = self.root / "raw"
        self.raw.mkdir()
        self.stage = self.root / "stage"
        self.typed = self.root / "typed"
        self.silver = self.root / "silver"
        rows = []
        # Two identical physical receipts, a conflicting fix at the same instant,
        # and a valid receipt with an invalid coordinate (heard but not positioned).
        for lon, stamp in (("-74", "00:00:00"), ("-74", "00:00:00"),
                           ("-73", "00:00:00"), ("181.0", "00:01:00")):
            row = dict.fromkeys(HEADER, "")
            row.update(mmsi="368219290", base_date_time=f"{DAY} {stamp}",
                       longitude=lon, latitude="40", sog="0", vessel_type="70")
            rows.append([row[k] for k in HEADER])
        buf = io.StringIO(newline="")
        writer = csv.writer(buf)
        writer.writerow(HEADER)
        writer.writerows(rows)
        archive = self.raw / file_name(DAY)
        archive.write_bytes(subprocess.run(["zstd", "-q", "-c"],
                                           input=buf.getvalue().encode(),
                                           capture_output=True, check=True).stdout)
        rec = {"date": DAY, "url": BASE_URL + archive.name, "path": str(archive),
               "status": "complete", "server_bytes": archive.stat().st_size,
               "local_bytes": archive.stat().st_size, "sha256": sha256_of(archive),
               "etag": "0xAB12CD34", "validation": validate_file(archive, DAY)}
        (self.raw / "_manifest.jsonl").write_text(json.dumps(rec) + "\n")
        from ghost_ships.lake.stage import stage_day
        from ghost_ships.lake.parquet_day import write_typed_day
        stage_day(self.raw, DAY, self.stage, max_stage_bytes=1 << 20)
        self.typed_result = write_typed_day(self.raw, DAY, self.stage, self.typed,
                                            batch_rows=2, max_output_bytes=1 << 20)

    def write_day(self, **overrides):
        from ghost_ships.lake.silver_day import write_silver_day
        arguments = dict(spark=self.spark, raw_dir=self.raw, day=DAY,
                         source_stage_root=self.stage, typed_root=self.typed,
                         output_root=self.silver,
                         source_sha256=self.typed_result["source_sha256"],
                         source_snapshot=self.typed_result["source_snapshot"],
                         max_records=10, max_input_bytes=1 << 20,
                         max_output_bytes=1 << 20, verify_batch_rows=2)
        arguments.update(overrides)
        return write_silver_day(**arguments)

    def test_persisted_branches_have_exact_readback_and_source_identity(self):
        result = self.write_day()
        dest = Path(result["path"])
        self.assertEqual(result["counts"], {"heard_at": 4, "positions": 3})
        self.assertEqual(result["source_sha256"], self.typed_result["source_sha256"])
        self.assertEqual(result["source_snapshot"], self.typed_result["source_snapshot"])
        self.assertTrue((dest / ".ready").is_file())
        heard = self.spark.read.parquet(str(dest / "heard_at")).collect()
        positioned = self.spark.read.parquet(str(dest / "positions")).collect()
        self.assertEqual(len(heard), 4)
        self.assertEqual(len(positioned), 3)
        self.assertEqual(len({r.source_row_key for r in heard}), 4)
        self.assertEqual(sorted(r.duplicate_multiplicity for r in heard), [1, 1, 2, 2])
        self.assertTrue(all(r.same_time_conflict for r in positioned))
        self.assertEqual(sum(not r.has_valid_position for r in heard), 1)
        self.assertEqual({r.source_row_key for r in positioned},
                         {r.source_row_key for r in heard if r.has_valid_position})
        manifest = json.loads((dest / "manifest.json").read_text())
        self.assertEqual(manifest["counts"], result["counts"])
        self.assertEqual(manifest["files"], result["files"])
        self.assertTrue(result["schemas"]["heard_at"])
        self.assertTrue(result["schemas"]["positions"])
        self.assertFalse(list(self.silver.glob(".staging-*")))

    def test_explicit_source_hash_and_snapshot_are_required(self):
        for override in ({"source_sha256": "0" * 64},
                         {"source_snapshot": "f" * 64}):
            with self.subTest(override=override):
                with self.assertRaisesRegex(ValueError, "source identity"):
                    self.write_day(**override)
        self.assertFalse(list(self.silver.rglob(".ready")))

    def test_missing_or_corrupt_typed_input_never_creates_silver(self):
        typed_file = Path(self.typed_result["path"]) / "bronze.parquet"
        typed_file.unlink()
        with self.assertRaisesRegex(ValueError, "typed.*file|missing"):
            self.write_day()
        self.assertFalse(list(self.silver.rglob(".ready")))

    def test_unready_typed_input_never_creates_silver(self):
        (Path(self.typed_result["path"]) / ".ready").unlink()
        with self.assertRaisesRegex(ValueError, "unready"):
            self.write_day()
        self.assertFalse(list(self.silver.rglob(".ready")))

    def test_record_and_byte_budgets_reject_before_ready(self):
        for override in ({"max_records": 3}, {"max_input_bytes": 1},
                         {"max_output_bytes": 1}, {"verify_batch_rows": 0}):
            with self.subTest(override=override):
                with self.assertRaisesRegex(ValueError, "max_records|budget|positive"):
                    self.write_day(**override)
                self.assertFalse(list(self.silver.rglob(".ready")))

    def test_rerun_is_no_clobber_and_rejects_corrupt_parquet(self):
        first = self.write_day()
        self.assertEqual(self.write_day(), first)
        branch = next((Path(first["path"]) / "positions").glob("*.parquet"))
        branch.write_bytes(branch.read_bytes() + b"tampered")
        with self.assertRaisesRegex(ValueError, "checksum"):
            self.write_day()

    def test_linked_snapshot_parent_cannot_redirect_output_into_raw(self):
        self.silver.mkdir()
        (self.silver / self.typed_result["source_snapshot"]).symlink_to(
            self.raw, target_is_directory=True)
        before = set(self.raw.iterdir())
        with self.assertRaisesRegex(ValueError, "linked|overlap|source"):
            self.write_day()
        self.assertEqual(set(self.raw.iterdir()), before)

    def test_silver_schema_cannot_silently_lose_a_projected_column(self):
        from unittest.mock import patch
        from ghost_ships.lake import silver_day
        original = silver_day.project_silver_day

        def drop_projected_column(*args, **kwargs):
            views = original(*args, **kwargs)
            views["positions"] = views["positions"].drop("sog_knots")
            return views

        with patch.object(silver_day, "project_silver_day", side_effect=drop_projected_column):
            with self.assertRaisesRegex(ValueError, "schema"):
                self.write_day()
        self.assertFalse(list(self.silver.rglob(".ready")))

    def test_fsync_failure_after_marker_does_not_leave_false_ready(self):
        from unittest.mock import patch
        from ghost_ships.lake import silver_day
        with patch.object(silver_day, "_fsync_dir", side_effect=OSError("disk sync failed")):
            with self.assertRaisesRegex(OSError, "disk sync failed"):
                self.write_day()
        dest = self.silver / self.typed_result["source_snapshot"] / f"date={DAY}"
        self.assertFalse((dest / ".ready").exists())

    def test_crash_after_moving_branches_leaves_unready_day_for_manual_recovery(self):
        from unittest.mock import patch
        from ghost_ships.lake import silver_day
        original = silver_day._readback
        calls = 0

        def crash_after_move(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise RuntimeError("simulated crash before ready marker")
            return original(*args, **kwargs)

        with patch.object(silver_day, "_readback", side_effect=crash_after_move):
            with self.assertRaisesRegex(RuntimeError, "simulated crash"):
                self.write_day()
        dest = (self.silver / self.typed_result["source_snapshot"] / f"date={DAY}")
        self.assertTrue((dest / "manifest.json").is_file())
        self.assertFalse((dest / ".ready").exists())
        with self.assertRaisesRegex(ValueError, "unready"):
            self.write_day()


if __name__ == "__main__":
    unittest.main()
