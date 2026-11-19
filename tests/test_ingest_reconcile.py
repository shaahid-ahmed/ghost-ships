"""Reconciliation uses latest evidence and current disk, not historical success."""

from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from ghost_ships.ingest import download as dl
from test_ingest_validation import csv_text, ROW


class TestReconciliation(unittest.TestCase):
    def test_latest_failure_overrides_historical_success_and_ignores_other_dates(self):
        rows = [{"date": "2024-01-02", "status": "complete", "sha256": "old"},
                {"date": "2024-01-02", "status": "failed", "error": "decoder rejected"},
                {"date": "2024-02-01", "status": "complete", "sha256": "unrelated"}]
        report = dl.reconcile(["2024-01-02"], rows)
        self.assertEqual(report["complete"], [])
        self.assertEqual(report["failed"], ["2024-01-02"])
        self.assertFalse(report["is_complete"])

    def test_nonexistent_historical_file_is_not_complete(self):
        with tempfile.TemporaryDirectory() as tmp:
            rows = [{"date": "2024-01-02", "status": "complete", "sha256": "old",
                     "path": str(Path(tmp) / "ais-2024-01-02.csv.zst"), "local_bytes": 10,
                     "server_bytes": 10}]
            report = dl.reconcile(["2024-01-02"], rows)
            self.assertFalse(report["is_complete"])
            self.assertEqual(report["failed"], ["2024-01-02"])

    @unittest.skipUnless(shutil.which("zstd"), "external integration requires zstd")
    def test_subset_validates_current_disk_and_detects_same_size_change(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "ais-2024-01-02.csv.zst"
            body = subprocess.run(["zstd", "-q", "-c", "--check"], input=csv_text([ROW]).encode(),
                                  check=True, capture_output=True).stdout
            path.write_bytes(body)
            rows = [{"date": "2024-01-02", "path": str(path), "status": "complete",
                     "sha256": dl.sha256_of(path), "local_bytes": len(body), "server_bytes": len(body)},
                    {"date": "2024-02-01", "status": "failed"}]
            report = dl.reconcile(["2024-01-02"], rows)
            self.assertTrue(report["is_complete"])
            self.assertEqual(report["failed"], [])
            self.assertEqual(report["validation"]["2024-01-02"]["row_count"], 1)
            corrupt = bytearray(body)
            corrupt[-1] ^= 1
            path.write_bytes(corrupt)
            report = dl.reconcile(["2024-01-02"], rows)
            self.assertFalse(report["is_complete"])
            self.assertIn("2024-01-02", report["errors"])
