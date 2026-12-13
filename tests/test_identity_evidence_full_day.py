"""GS-08 full-day path: the archive binding and row-count reconciliation hold under
tampering, not just on a clean run.

Review of PR #41 (ae42c8d): the archive's SHA-256 was checked once against the GS-02
manifest, then a separate, later read fed the decoder -- a file swapped on disk between
the two reads could carry the old (now stale) digest past the script with no error, and
nothing reconciled the number of rows actually read against the validated manifest count.
These tests reproduce that gap against the fixed script: a swap or truncation after the
manifest check must fail closed (no summary printed as success), and a row-count mismatch
must stop the run before pass 2, not after.
"""
import csv
import importlib.util
import io
import json
import pathlib
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.ingest.download import BASE_URL, file_name, sha256_of  # noqa: E402
from ghost_ships.ingest.validation import HEADER, validate_file  # noqa: E402

spec = importlib.util.spec_from_file_location(
    "identity_evidence_full_day", ROOT / "scripts/identity_evidence_full_day.py")
full_day = importlib.util.module_from_spec(spec)
spec.loader.exec_module(full_day)

DAY = "2024-01-02"
NY = (-73.8, 40.5)


def _archive_bytes(rows):
    buf = io.StringIO(newline="")
    writer = csv.writer(buf)
    writer.writerow(HEADER)
    writer.writerows(rows)
    return subprocess.run(["zstd", "-q", "-c"], input=buf.getvalue().encode(),
                          check=True, capture_output=True).stdout


def _row(mmsi, time, lonlat):
    raw = {k: "" for k in HEADER}
    raw.update(mmsi=mmsi, base_date_time=f"{DAY} {time}", longitude=str(lonlat[0]),
              latitude=str(lonlat[1]), sog="0.0", transceiver="A")
    return [raw[k] for k in HEADER]


class FullDayTamperTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.raw_dir = pathlib.Path(self.tmp.name)
        self.path = self.raw_dir / file_name(DAY)
        self.rows = [_row("368000001", "00:00:00", NY)]
        self.path.write_bytes(_archive_bytes(self.rows))
        self._write_manifest()

    def _write_manifest(self):
        report = validate_file(self.path, DAY)
        record = {"date": DAY, "url": BASE_URL + self.path.name, "path": str(self.path),
                  "status": "complete", "server_bytes": self.path.stat().st_size,
                  "local_bytes": self.path.stat().st_size, "sha256": sha256_of(self.path),
                  "etag": "0xAB12CD34", "validation": report}
        (self.raw_dir / "_manifest.jsonl").write_text(json.dumps(record) + "\n")
        return record

    def run_full_day(self):
        """Returns (exit_code, combined stdout+stderr text)."""
        workdir = self.raw_dir / "work"
        workdir.mkdir(exist_ok=True)
        argv = ["--date", DAY, "--raw-dir", str(self.raw_dir), "--buckets", "2",
               "--workdir", str(workdir)]
        out, err = io.StringIO(), io.StringIO()
        with patch("sys.stdout", out), patch("sys.stderr", err):
            rc = full_day.main(argv)
        return rc, out.getvalue() + err.getvalue()

    def test_clean_run_succeeds_and_reconciles_row_count(self):
        rc, text = self.run_full_day()
        self.assertEqual(rc, 0)
        summary = json.loads(text)
        self.assertEqual(summary["projection_counts"]["raw"], 1)

    def test_archive_swapped_after_manifest_check_fails_closed(self):
        # The manifest check passes once (records the true digest), then -- before the
        # decoder opens the file -- the archive on disk is replaced with different rows
        # under the same name. The stale digest must not ride through to a reported result.
        real_verify = full_day.verify_input_set
        swapped = {"done": False}

        def swap_then_verify(raw_dir, days):
            result = real_verify(raw_dir, days)
            if not swapped["done"]:
                swapped["done"] = True
                self.path.write_bytes(_archive_bytes(self.rows + [_row(
                    "368000002", "00:01:00", NY)]))
            return result

        with patch.object(full_day, "verify_input_set", side_effect=swap_then_verify):
            rc, text = self.run_full_day()
        self.assertEqual(rc, 2)
        self.assertIn("BLOCKED", text)
        # No summary claiming a result (stale digest, wrong row count) was ever printed.
        self.assertNotIn("projection_counts", text)

    def test_archive_truncated_after_manifest_check_fails_closed(self):
        real_verify = full_day.verify_input_set
        truncated = {"done": False}

        def truncate_then_verify(raw_dir, days):
            result = real_verify(raw_dir, days)
            if not truncated["done"]:
                truncated["done"] = True
                data = self.path.read_bytes()
                self.path.write_bytes(data[: len(data) // 2])
            return result

        with patch.object(full_day, "verify_input_set", side_effect=truncate_then_verify):
            rc, text = self.run_full_day()
        self.assertEqual(rc, 2)
        self.assertIn("BLOCKED", text)
        self.assertNotIn("projection_counts", text)

    def test_row_count_mismatch_stops_before_pass_two(self):
        # Defense in depth: even if the consumed-byte hash somehow matched (a future
        # decode-path divergence, not reachable via this fixture), a rows_read count that
        # disagrees with the validated GS-02 manifest must still stop the run before the
        # per-bucket pass-2 check runs at all.
        real_partition_records = full_day.partition_records

        def lying_partition_records(records, workdir, **kw):
            real = real_partition_records(records, workdir, **kw)
            return {**real, "raw": real["raw"] + 1}

        with patch.object(full_day, "partition_records", side_effect=lying_partition_records), \
             patch.object(full_day, "check_partitioned",
                         side_effect=AssertionError("pass 2 must not run")) as pass2:
            rc, text = self.run_full_day()
        self.assertEqual(rc, 2)
        self.assertIn("BLOCKED", text)
        self.assertIn("manifest row count", text)
        pass2.assert_not_called()


if __name__ == "__main__":
    unittest.main()
