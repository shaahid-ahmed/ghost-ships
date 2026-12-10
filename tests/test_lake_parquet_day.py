"""GS-05 local typed bronze/quarantine Parquet pilot; no silver publication."""
import csv
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.ingest.download import BASE_URL, file_name, sha256_of
from ghost_ships.ingest.validation import HEADER, validate_file

DAY = "2024-01-02"


class TypedBronzePilotTests(unittest.TestCase):
    def setUp(self):
        try:
            import pyarrow  # noqa: F401 - this suite is enabled in the optional Parquet CI job
        except ImportError:
            self.skipTest("hash-locked optional pyarrow is not installed")
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.raw = self.root / "raw"
        self.raw.mkdir()
        self.stage = self.root / "stage"
        self.typed = self.root / "typed"
        raw_rows = []
        for lon, stamp in (("-74", f"{DAY} 00:00:00"),
                           ("-74", f"{DAY} 00:00:00"),
                           ("181.0", f"{DAY} 00:01:00"),
                           ("-73", "2024-01-03 00:00:00")):
            row = dict.fromkeys(HEADER, "")
            row.update(mmsi="368219290", base_date_time=stamp, longitude=lon,
                       latitude="40", sog="0", vessel_type="70", transceiver="A")
            raw_rows.append([row[k] for k in HEADER])
        buf = io.StringIO(newline="")
        writer = csv.writer(buf)
        writer.writerow(HEADER)
        writer.writerows(raw_rows)
        path = self.raw / file_name(DAY)
        path.write_bytes(subprocess.run(["zstd", "-q", "-c"], input=buf.getvalue().encode(),
                                        capture_output=True, check=True).stdout)
        report = validate_file(path, DAY)
        rec = {"date": DAY, "url": BASE_URL + path.name, "path": str(path),
               "status": "complete", "server_bytes": path.stat().st_size,
               "local_bytes": path.stat().st_size, "sha256": sha256_of(path),
               "etag": "0xAB12CD34", "validation": report}
        (self.raw / "_manifest.jsonl").write_text(json.dumps(rec) + "\n")
        from ghost_ships.lake.stage import stage_day
        stage_day(self.raw, DAY, self.stage, max_stage_bytes=1 << 20)

    def convert(self, **kwargs):
        from ghost_ships.lake.parquet_day import write_typed_day
        return write_typed_day(self.raw, DAY, self.stage, self.typed,
                               batch_rows=2, max_output_bytes=1 << 20, **kwargs)

    def test_full_source_day_conserves_typed_bronze_and_quarantine(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        result = self.convert()
        dest = Path(result["path"])
        self.assertEqual(result["counts"], {"bronze": 3, "quarantine": 1})
        self.assertEqual(result["receipt_count"], 3)
        self.assertEqual(result["valid_position_count"], 2)
        self.assertEqual(result["quarantine_by_reason"], {"outside_source_date": 1})
        self.assertEqual(result["row_count"], 4)
        self.assertEqual(result["status"], "typed_bronze_pilot_not_silver")
        self.assertEqual(result["source_stage_rows_sha256"],
                         json.loads((self.stage / result["source_snapshot"] /
                                     f"date={DAY}" / "manifest.json").read_text())["rows_sha256"])
        self.assertTrue((dest / ".ready").is_file())
        self.assertEqual(sorted(result["files"]), ["bronze.parquet", "quarantine.parquet"])
        bronze = pq.read_table(dest / "bronze.parquet").to_pylist()
        quarantine = pq.read_table(dest / "quarantine.parquet").to_pylist()
        self.assertEqual([r["source_ordinal"] for r in bronze], [1, 2, 3])
        self.assertEqual([r["source_ordinal"] for r in quarantine], [4])
        self.assertEqual(len({r["source_row_key"] for r in bronze + quarantine}), 4)
        self.assertEqual(bronze[0]["raw_longitude"], "-74")
        self.assertEqual(bronze[2]["raw_longitude"], "181.0")
        self.assertIsNone(bronze[2]["parsed_longitude"])
        self.assertEqual(bronze[2]["parsed_latitude"], 40.0)
        self.assertFalse(bronze[2]["has_valid_position"])
        self.assertIn("longitude:sentinel", bronze[2]["qc_flags"])
        self.assertIsNotNone(bronze[2]["event_time_utc"])
        self.assertEqual(bronze[0]["parsed_vessel_type"], 70)
        self.assertEqual(quarantine[0]["reason"], "outside_source_date")
        self.assertEqual(quarantine[0]["raw_base_date_time"], "2024-01-03 00:00:00")
        self.assertIsNone(quarantine[0]["event_time_utc"])
        self.assertEqual(pq.read_metadata(dest / "bronze.parquet").num_rows, 3)
        self.assertEqual(pq.read_metadata(dest / "quarantine.parquet").num_rows, 1)
        self.assertEqual(pq.read_schema(dest / "bronze.parquet").field("event_time_utc").type,
                         pa.timestamp("us", tz="UTC"))
        self.assertEqual(pq.read_schema(dest / "bronze.parquet").field("parsed_longitude").type,
                         pa.float64())

    def test_rerun_verifies_existing_parquet_digest_instead_of_replacing(self):
        first = self.convert()
        from ghost_ships.lake.parquet_day import write_typed_day
        self.assertEqual(self.convert(), first)
        file = Path(first["path"]) / "bronze.parquet"
        file.write_bytes(file.read_bytes() + b"tampered")
        with self.assertRaisesRegex(ValueError, "existing.*digest|existing.*file"):
            self.convert()

    def test_rerun_rejects_quarantine_reason_totals_that_disagree(self):
        import hashlib
        first = self.convert()
        dest = Path(first["path"])
        manifest = dest / "manifest.json"
        forged = json.loads(manifest.read_text())
        forged["quarantine_by_reason"] = {}
        manifest.write_text(json.dumps(forged))
        (dest / ".ready").write_text(hashlib.sha256(manifest.read_bytes()).hexdigest() + "\n")
        with self.assertRaisesRegex(ValueError, "quarantine.*reason"):
            self.convert()

    def test_unready_source_stage_cannot_write_parquet(self):
        from ghost_ships.lake.stage import stage_day
        stage = stage_day(self.raw, DAY, self.stage, max_stage_bytes=1 << 20)
        (Path(stage["path"]) / ".ready").unlink()
        with self.assertRaisesRegex(ValueError, "unready"):
            self.convert()
        self.assertFalse(list(self.typed.rglob("*.parquet")))

    def test_output_budget_refuses_partial_publication(self):
        from ghost_ships.lake.parquet_day import write_typed_day
        with self.assertRaisesRegex(ValueError, "budget"):
            write_typed_day(self.raw, DAY, self.stage, self.typed,
                            batch_rows=2, max_output_bytes=1)
        self.assertFalse(list(self.typed.rglob(".ready")))

    def test_classifier_valid_integer_outside_int64_fails_closed(self):
        from ghost_ships.ingest.validation import HEADER, classify
        from ghost_ships.lake.bronze import adapt_row
        from ghost_ships.lake.parquet_day import _typed_row
        stage = json.loads(next(self.stage.rglob("manifest.json")).read_text())
        raw = json.loads(next(self.stage.rglob("rows.jsonl")).read_text().splitlines()[0])["raw"]
        raw["vessel_type"] = "9223372036854775808"
        self.assertEqual(classify("vessel_type", raw["vessel_type"]), "valid")
        record = adapt_row([raw[k] for k in HEADER], source_date=DAY,
                           source_sha256=stage["source_sha256"], ordinal=1)
        with self.assertRaisesRegex(ValueError, "int64|typed numeric"):
            _typed_row(record, stage, 1)

    def test_derived_qc_mismatch_in_stage_is_refused(self):
        from ghost_ships.lake.parquet_day import _typed_row
        stage = json.loads(next(self.stage.rglob("manifest.json")).read_text())
        records = [json.loads(line) for line in next(self.stage.rglob("rows.jsonl")).read_text().splitlines()]
        bad = records[2]  # sentinel longitude, so qc_flags must not be empty
        bad["qc_flags"] = []
        with self.assertRaisesRegex(ValueError, "derived|QC|raw"):
            _typed_row(bad, stage, 3)

    def test_private_ready_output_and_no_success_temp_directory(self):
        import stat
        result = self.convert()
        dest = Path(result["path"])
        self.assertEqual(stat.S_IMODE(dest.stat().st_mode), 0o700)
        self.assertFalse(list(self.typed.glob(".staging-*")))

    def test_absurd_batch_budget_is_rejected_before_buffering(self):
        from ghost_ships.lake.parquet_day import write_typed_day
        with self.assertRaisesRegex(ValueError, "batch_rows.*bound"):
            write_typed_day(self.raw, DAY, self.stage, self.typed,
                            batch_rows=10**12, max_output_bytes=1 << 20)
        self.assertFalse(list(self.typed.glob(".staging-*")))

    def test_swapped_output_root_cannot_redirect_parquet_into_raw(self):
        from ghost_ships.lake import parquet_day
        from ghost_ships.lake.stage import stage_day
        output = self.typed.resolve()
        before = {p.name for p in self.raw.iterdir()}
        swapped = False
        def swap(*args):
            nonlocal swapped
            result = stage_day(*args)
            if not swapped:
                swapped = True
                output.mkdir(parents=True, exist_ok=True)
                output.rename(self.root / "old-output-root")
                output.symlink_to(self.raw, target_is_directory=True)
            return result
        with patch.object(parquet_day, "stage_day", side_effect=swap):
            with self.assertRaisesRegex(ValueError, "output.*changed|raw"):
                self.convert()
        self.assertEqual({p.name for p in self.raw.iterdir()}, before)


if __name__ == "__main__":
    unittest.main()
