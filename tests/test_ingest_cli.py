"""Subprocess CLI tests on synthetic local files; no network."""
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

from test_ingest_validation import csv_text, ROW

ROOT = Path(__file__).resolve().parents[1]


class TestVerificationCLI(unittest.TestCase):
    @unittest.skipUnless(shutil.which("zstd"), "external integration requires zstd")
    def test_three_contiguous_days_produce_only_aggregate_reports(self):
        with tempfile.TemporaryDirectory() as tmp:
            raw = Path(tmp) / "raw"
            raw.mkdir()
            dates = [f"2024-01-{day:02}" for day in (1, 2, 3)]
            for date in dates:
                row = ROW.copy()
                row[1] = date + " 00:00:00"
                body = subprocess.run(["zstd", "-q", "-c"], input=csv_text([row]).encode(),
                                      capture_output=True, check=True).stdout
                (raw / f"ais-{date}.csv.zst").write_bytes(body)
            before = {p.name: p.read_bytes() for p in raw.iterdir()}
            output = Path(tmp) / "reports"
            result = subprocess.run([sys.executable, "scripts/verify_pilot.py", "--raw-dir", str(raw),
                                     "--output-dir", str(output), "--budget-gib", "1", "--dates", *dates],
                                    cwd=ROOT, text=True, capture_output=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            summary = json.loads((output / "summary.json").read_text())
            self.assertTrue(summary["is_complete"])
            self.assertTrue(summary["contiguous"])
            self.assertEqual(summary["total_rows"], 3)
            self.assertEqual(summary["receipt_disposition"], {"usable": 3, "unusable": 0})
            self.assertEqual(len(summary["files"]), 3)
            self.assertEqual(len(list(output.glob("2024-*.json"))), 3)
            self.assertEqual(before, {p.name: p.read_bytes() for p in raw.iterdir()})
            for report in output.glob("*.json"):
                self.assertNotIn(ROW[0], report.read_text())
                self.assertNotIn(ROW[7], report.read_text())

    @unittest.skipUnless(shutil.which("zstd"), "external integration requires zstd")
    def test_prior_manifest_checksum_is_checked_without_mutating_it(self):
        with tempfile.TemporaryDirectory() as tmp:
            raw = Path(tmp) / "raw"
            raw.mkdir()
            body = subprocess.run(["zstd", "-q", "-c"], input=csv_text([ROW]).encode(),
                                  capture_output=True, check=True).stdout
            (raw / "ais-2024-01-02.csv.zst").write_bytes(body)
            manifest = raw / "_manifest.jsonl"
            original = json.dumps({"date": "2024-01-02", "status": "complete", "sha256": "0" * 64,
                                   "local_bytes": len(body), "server_bytes": len(body)}) + "\n"
            manifest.write_text(original)
            output = Path(tmp) / "reports"
            result = subprocess.run([sys.executable, "scripts/verify_pilot.py", "--raw-dir", str(raw),
                                     "--output-dir", str(output), "--dates", "2024-01-02"],
                                    cwd=ROOT, capture_output=True, text=True)
            self.assertEqual(result.returncode, 1, result.stderr)
            report = json.loads((output / "2024-01-02.json").read_text())
            self.assertIn("checksum", report["error"])
            self.assertEqual(manifest.read_text(), original)

    @unittest.skipUnless(shutil.which("zstd"), "external integration requires zstd")
    def test_reconcile_cli_uses_the_requested_raw_root_not_stale_manifest_path(self):
        import hashlib
        with tempfile.TemporaryDirectory() as tmp:
            raw = Path(tmp) / "raw"
            raw.mkdir()
            name = "ais-2024-01-02.csv.zst"
            body = subprocess.run(["zstd", "-q", "-c"], input=csv_text([ROW]).encode(),
                                  capture_output=True, check=True).stdout
            (raw / name).write_bytes(body)
            record = {"date": "2024-01-02", "status": "complete", "sha256": hashlib.sha256(body).hexdigest(),
                      "local_bytes": len(body), "server_bytes": len(body), "path": "old/relative/root/" + name}
            (raw / "_manifest.jsonl").write_text(json.dumps(record) + "\n")
            result = subprocess.run([sys.executable, "scripts/ingest.py", "--raw-dir", str(raw),
                                     "--reconcile", "2024-01-02"], cwd=ROOT, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
            self.assertTrue(json.loads(result.stdout)["is_complete"])

    def test_shell_entrypoint_forwards_help_and_is_not_a_success_stub(self):
        result = subprocess.run(["bash", str(ROOT / "scripts/download_marinecadastre.sh"), "--help"],
                                cwd=ROOT, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("--budget-gib", result.stdout)
        result = subprocess.run(["bash", str(ROOT / "scripts/download_marinecadastre.sh")],
                                cwd=ROOT, capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertNotIn("Not implemented", result.stderr)

    def test_preflight_rejects_unbounded_budgets_and_duplicate_dates(self):
        with tempfile.TemporaryDirectory() as tmp:
            raw = Path(tmp) / "raw"
            raw.mkdir()
            (raw / "ais-2024-01-02.csv.zst").write_bytes(b"fixture")
            for budget in ["nan", "inf", "-1", "0", "0.000000001"]:
                output = Path(tmp) / "reports"
                result = subprocess.run([sys.executable, "scripts/verify_pilot.py", "--raw-dir", str(raw),
                                         "--output-dir", str(output), "--dates", "2024-01-02",
                                         "--budget-gib", budget], cwd=ROOT, capture_output=True, text=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(output.exists())
            output = Path(tmp) / "reports"
            result = subprocess.run([sys.executable, "scripts/verify_pilot.py", "--raw-dir", str(raw),
                                     "--output-dir", str(output), "--dates", "2024-01-02", "2024-01-02"],
                                    cwd=ROOT, capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
