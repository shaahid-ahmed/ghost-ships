"""GS-05 #22: row-level quarantine vs fail-closed for structural CSV defects.

A day with cleanly-framed wrong-width or blank records must validate with those
records quarantined (counts conserved, reason preserved), while genuinely
unrecoverable corruption (non-UTF-8, CSV syntax, bad header, decoder failure,
no data rows) still fails the whole day closed. All identifiers are synthetic.
"""
import csv
import io
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from ghost_ships.ingest import validation as val

HEADER = val.HEADER
ROW = ["367000001", "2024-01-02 00:00:00", "-73", "40", "1.2", "90", "90",
       "SYNTHETIC", "IMO1234567", "TEST", "70", "0", "12", "3", "1", "70", "A"]
DAY = "2024-01-02"


def csv_text(rows, header=HEADER):
    stream = io.StringIO(newline="")
    writer = csv.writer(stream)
    writer.writerow(header)
    writer.writerows(rows)
    return stream.getvalue()


class StructuralQuarantinePolicy(unittest.TestCase):
    def test_inspect_reports_versioned_structural_quarantine_conserving_rows(self):
        # One good row, one short (16), one long (18); csv emits a [] for a blank line.
        text = csv_text([ROW, ROW[:-1], ROW + ["extra"]]) + "\n"
        report = val.inspect_csv(io.StringIO(text), DAY)
        self.assertEqual(report["quarantine_policy_version"], val.QUARANTINE_POLICY_VERSION)
        sd = report["structural_disposition"]
        self.assertEqual(sd["bronze_candidate"], 1)
        self.assertEqual(sd["quarantine"], 3)
        self.assertEqual(sd["by_reason"], {"blank_record": 1, "wrong_field_count": 2})
        self.assertEqual(sd["bronze_candidate"] + sd["quarantine"], report["row_count"])

    def test_clean_day_has_zero_structural_quarantine(self):
        report = val.inspect_csv(io.StringIO(csv_text([ROW, ROW])), DAY)
        sd = report["structural_disposition"]
        self.assertEqual(sd, {"bronze_candidate": 2, "quarantine": 0,
                              "by_reason": {"blank_record": 0, "wrong_field_count": 0}})


@unittest.skipUnless(shutil.which("zstd"), "external integration requires zstd")
class FailClosedVsQuarantine(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "synthetic.csv.zst"

    def write(self, text):
        self.path.write_bytes(subprocess.run(["zstd", "-q", "-c", "--check"],
                              input=text if isinstance(text, bytes) else text.encode(),
                              check=True, capture_output=True).stdout)

    def test_wrong_width_and_blank_rows_validate_with_quarantine(self):
        self.write(csv_text([ROW, ROW[:-1]]) + "\n" + ",".join(ROW + ["x"]) + "\n")
        report = val.validate_file(self.path, DAY)
        self.assertEqual(report["status"], "validated")
        self.assertEqual(report["row_count"], 4)  # 1 good + short + blank + long
        self.assertEqual(report["structural_disposition"]["quarantine"], 3)
        self.assertEqual(report["quarantine_policy_version"], val.QUARANTINE_POLICY_VERSION)

    def test_a_day_whose_only_row_is_wrong_width_still_validates(self):
        self.write(csv_text([ROW[:-1]]))
        report = val.validate_file(self.path, DAY)
        self.assertEqual(report["status"], "validated")
        self.assertEqual(report["structural_disposition"]["bronze_candidate"], 0)
        self.assertEqual(report["structural_disposition"]["quarantine"], 1)

    def test_unrecoverable_corruption_still_fails_closed(self):
        cases = {
            "non_utf8": b"\xff\xfe" + csv_text([ROW]).encode(),
            "bad_header": csv_text([ROW], HEADER[::-1]),
            "csv_syntax": csv_text([ROW]) + '"unterminated',
            "no_rows": csv_text([]),
        }
        for name, text in cases.items():
            with self.subTest(name=name):
                self.write(text)
                with self.assertRaises(val.ValidationError):
                    val.validate_file(self.path, DAY)


@unittest.skipUnless(shutil.which("zstd"), "external integration requires zstd")
class SourceAndStageCarryQuarantine(unittest.TestCase):
    def setUp(self):
        from ghost_ships.ingest.download import BASE_URL, file_name, sha256_of
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.raw = self.root / "raw"
        self.raw.mkdir()
        self.stage = self.root / "bronze"
        # Good receipt, a short (16-field) record and a blank line, then another good one.
        body = (csv_text([ROW]) + ",".join(ROW[:-1]) + "\n" + "\n" + ",".join(ROW) + "\n")
        self.path = self.raw / file_name(DAY)
        self.path.write_bytes(subprocess.run(["zstd", "-q", "-c"], input=body.encode(),
                              check=True, capture_output=True).stdout)
        report = val.validate_file(self.path, DAY)
        self.assertEqual(report["status"], "validated")
        rec = {"date": DAY, "url": BASE_URL + self.path.name, "path": str(self.path),
               "status": "complete", "server_bytes": self.path.stat().st_size,
               "local_bytes": self.path.stat().st_size, "sha256": sha256_of(self.path),
               "etag": "0xAB12CD34", "validation": report}
        (self.raw / "_manifest.jsonl").write_text(json.dumps(rec) + "\n")

    def test_verify_input_set_accepts_a_quarantined_day_and_carries_policy(self):
        from ghost_ships.lake.source import verify_input_set
        verified = verify_input_set(self.raw, [DAY])
        self.assertEqual(verified["quarantine_policy_version"], val.QUARANTINE_POLICY_VERSION)
        self.assertEqual(verified["row_counts"][DAY], 4)

    def test_stage_day_quarantines_wrong_width_and_blank_conserving_counts(self):
        from ghost_ships.lake.stage import stage_day
        result = stage_day(self.raw, DAY, self.stage, max_stage_bytes=1 << 20)
        self.assertEqual(result["row_count"], 4)
        self.assertEqual(result["counts"], {"bronze": 2, "quarantine": 2})
        self.assertEqual(result["quarantine_policy_version"], val.QUARANTINE_POLICY_VERSION)
        dest = Path(result["path"])
        with (dest / "rows.jsonl").open() as fh:
            staged = [json.loads(line) for line in fh]
        self.assertEqual([r["disposition"] for r in staged],
                         ["bronze", "quarantine", "quarantine", "bronze"])
        self.assertEqual([r["reason"] for r in staged[1:3]],
                         ["wrong_field_count", "wrong_field_count"])
        # Quarantined records keep their physical evidence and ordinal, no invented receipt.
        self.assertEqual([r["source_ordinal"] for r in staged], [1, 2, 3, 4])
        self.assertTrue(all(r.get("raw_fields") is not None for r in staged[1:3]))


@unittest.skipUnless(shutil.which("zstd"), "external integration requires zstd")
class LegacyRecordsBeforeThePolicyStillVerify(unittest.TestCase):
    """A day ingested before this policy has only format_valid; it must still verify."""
    def setUp(self):
        from ghost_ships.ingest.download import BASE_URL, file_name, sha256_of
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.raw = self.root / "raw"
        self.raw.mkdir()
        self.stage = self.root / "bronze"
        self.path = self.raw / file_name(DAY)
        self.path.write_bytes(subprocess.run(["zstd", "-q", "-c"], input=csv_text([ROW, ROW]).encode(),
                              check=True, capture_output=True).stdout)
        report = val.validate_file(self.path, DAY)
        # Simulate a pre-policy GS-02 record: drop the fields this PR added.
        report.pop("quarantine_policy_version", None)
        report.pop("structural_disposition", None)
        self.assertNotIn("quarantine_policy_version", report)
        self.assertTrue(report["format_valid"])
        rec = {"date": DAY, "url": BASE_URL + self.path.name, "path": str(self.path),
               "status": "complete", "server_bytes": self.path.stat().st_size,
               "local_bytes": self.path.stat().st_size, "sha256": sha256_of(self.path),
               "etag": "0xAB12CD34", "validation": report}
        (self.raw / "_manifest.jsonl").write_text(json.dumps(rec) + "\n")

    def test_verify_input_set_accepts_legacy_record_as_v1_zero_quarantine(self):
        from ghost_ships.lake.source import verify_input_set
        verified = verify_input_set(self.raw, [DAY])
        self.assertEqual(verified["quarantine_policy_version"], val.QUARANTINE_POLICY_VERSION)
        self.assertEqual(verified["row_counts"][DAY], 2)

    def test_stage_day_stages_a_legacy_clean_day(self):
        from ghost_ships.lake.stage import stage_day
        result = stage_day(self.raw, DAY, self.stage, max_stage_bytes=1 << 20)
        self.assertEqual(result["counts"], {"bronze": 2, "quarantine": 0})


class ExistingCleanStagePredatingThePolicy(unittest.TestCase):
    def test_existing_clean_stage_without_policy_key_is_accepted(self):
        import hashlib
        from ghost_ships.lake import stage as stage_mod
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        dest = Path(tmp.name) / "snap" / f"date={DAY}"
        dest.mkdir(parents=True)
        (dest / "rows.jsonl").write_text('{"disposition":"bronze"}\n')
        rows_sha = hashlib.sha256((dest / "rows.jsonl").read_bytes()).hexdigest()
        # A legacy stage manifest: clean (0 quarantine), no quarantine_policy_version key.
        manifest = {"status": "validated_stage_not_lake", "source_date": DAY,
                    "source_file": f"ais-{DAY}.csv.zst", "source_sha256": "a" * 64,
                    "source_snapshot": "b" * 64, "verified_source_days": {DAY: "a" * 64},
                    "row_count": 1, "counts": {"bronze": 1, "quarantine": 0},
                    "rows_sha256": rows_sha}
        (dest / "manifest.json").write_text(json.dumps(manifest, sort_keys=True))
        (dest / ".ready").write_text(hashlib.sha256((dest / "manifest.json").read_bytes()).hexdigest() + "\n")
        expected = {k: manifest[k] for k in ("status", "source_date", "source_file",
                    "source_sha256", "source_snapshot", "verified_source_days", "row_count")}
        expected["quarantine_policy_version"] = val.QUARANTINE_POLICY_VERSION
        got = stage_mod._existing_stage(dest, expected)
        self.assertEqual(got["counts"], {"bronze": 1, "quarantine": 0})


if __name__ == "__main__":
    unittest.main()
