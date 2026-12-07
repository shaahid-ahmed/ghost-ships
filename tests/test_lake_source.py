"""GS-05 source-set identity must follow current verified bytes, not caller claims."""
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

from ghost_ships.ingest.download import BASE_URL, file_name, sha256_of  # noqa: E402
from ghost_ships.ingest.validation import HEADER, validate_file  # noqa: E402


class SourceSetTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.raw_dir = Path(self.tmp.name)

    def day(self, date):
        name = file_name(date)
        buf = io.StringIO(newline="")
        writer = csv.writer(buf)
        writer.writerow(HEADER)
        raw = {key: "" for key in HEADER}
        raw.update(mmsi="368219290", base_date_time=f"{date} 00:00:00",
                   longitude="-94.8712", latitude="29.37603", sog="0.0", transceiver="A")
        writer.writerow([raw[key] for key in HEADER])
        content = buf.getvalue().encode()
        path = self.raw_dir / name
        path.write_bytes(subprocess.run(["zstd", "-q", "-c"], input=content,
                                        capture_output=True, check=True).stdout)
        report = validate_file(path, date)
        record = {"date": date, "url": BASE_URL + name, "path": str(path),
                  "status": "complete", "server_bytes": path.stat().st_size,
                  "local_bytes": path.stat().st_size, "sha256": sha256_of(path),
                  "etag": "0xAB12CD34", "validation": report}
        with (self.raw_dir / "_manifest.jsonl").open("a") as fh:
            fh.write(json.dumps(record) + "\n")
        return path, record

    def latest(self, record):
        with (self.raw_dir / "_manifest.jsonl").open("a") as fh:
            fh.write(json.dumps(record) + "\n")

    def test_two_days_are_verified_and_order_independent(self):
        from ghost_ships.lake.source import verify_input_set
        self.day("2024-01-02")
        self.day("2024-01-01")
        result = verify_input_set(self.raw_dir, ["2024-01-02", "2024-01-01"])
        self.assertEqual(list(result["source_hashes"]), ["2024-01-01", "2024-01-02"])
        self.assertEqual(result["row_counts"], {"2024-01-01": 1, "2024-01-02": 1})
        self.assertEqual(result["total_rows"], 2)
        self.assertEqual(result, verify_input_set(self.raw_dir, ["2024-01-01", "2024-01-02"]))
        self.assertEqual(len(result["source_snapshot"]), 64)

    def test_changed_disk_bytes_fail_even_when_size_matches(self):
        from ghost_ships.lake.source import verify_input_set
        path, _ = self.day("2024-01-02")
        data = bytearray(path.read_bytes())
        data[-1] ^= 1
        path.write_bytes(data)
        with self.assertRaises(ValueError):
            verify_input_set(self.raw_dir, ["2024-01-02"])

    def test_latest_failure_overrides_old_complete_row(self):
        from ghost_ships.lake.source import verify_input_set
        _, rec = self.day("2024-01-02")
        self.latest({**rec, "status": "failed"})
        with self.assertRaisesRegex(ValueError, "latest|complete"):
            verify_input_set(self.raw_dir, ["2024-01-02"])

    def test_foreign_url_or_disagreeing_validation_cannot_anchor_snapshot(self):
        from ghost_ships.lake.source import verify_input_set
        _, rec = self.day("2024-01-02")
        self.latest({**rec, "url": "https://example.org/ais-2024-01-02.csv.zst"})
        with self.assertRaises(ValueError):
            verify_input_set(self.raw_dir, ["2024-01-02"])
        self.latest({**rec, "validation": {**rec["validation"], "row_count": 2}})
        with self.assertRaises(ValueError):
            verify_input_set(self.raw_dir, ["2024-01-02"])

    def test_manifest_append_during_validation_invalidates_snapshot(self):
        from ghost_ships.lake import source
        _, rec = self.day("2024-01-02")
        original_reconcile = source.reconcile
        def append_failure(*args, **kwargs):
            result = original_reconcile(*args, **kwargs)
            # Simulates a non-cooperating writer that ignores the manifest lock.
            self.latest({**rec, "status": "failed"})
            return result
        with patch.object(source, "reconcile", side_effect=append_failure):
            with self.assertRaisesRegex(ValueError, "manifest.*changed"):
                source.verify_input_set(self.raw_dir, ["2024-01-02"])

    def test_manifest_paths_must_identify_the_reconciled_archive(self):
        from ghost_ships.lake.source import verify_input_set
        _, rec = self.day("2024-01-02")
        with tempfile.TemporaryDirectory() as outside:
            foreign = Path(outside) / file_name("2024-01-02")
            foreign.write_bytes((self.raw_dir / foreign.name).read_bytes())
            self.latest({**rec, "path": str(foreign)})
            with self.assertRaisesRegex(ValueError, "path|identity"):
                verify_input_set(self.raw_dir, ["2024-01-02"])
            self.latest({**rec, "validation": {**rec["validation"], "path": str(foreign)}})
            with self.assertRaisesRegex(ValueError, "path|validation"):
                verify_input_set(self.raw_dir, ["2024-01-02"])

    def test_missing_or_weak_etag_is_not_a_verified_acquisition(self):
        from ghost_ships.lake.source import verify_input_set
        _, rec = self.day("2024-01-02")
        for bad in (None, "W/\"weak\"", "unquoted-gibberish"):
            self.latest({**rec, "etag": bad})
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "identity|ETag"):
                verify_input_set(self.raw_dir, ["2024-01-02"])

    def test_missing_duplicate_and_out_of_release_days_fail_closed(self):
        from ghost_ships.lake.source import verify_input_set
        self.day("2024-01-02")
        for days in ([], ["2024-01-02", "2024-01-02"],
                     ["2024-01-03"], ["2025-01-02"]):
            with self.subTest(days=days), self.assertRaises(ValueError):
                verify_input_set(self.raw_dir, days)


if __name__ == "__main__":
    unittest.main()
