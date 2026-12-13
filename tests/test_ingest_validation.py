"""Synthetic CSV and real zstd integration; never contacts the provider."""
import csv
import io
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from ghost_ships.ingest import validation as val

HEADER = "mmsi,base_date_time,longitude,latitude,sog,cog,heading,vessel_name,imo,call_sign,vessel_type,status,length,width,draft,cargo,transceiver".split(",")
ROW = ["367000001", "2024-01-02 00:00:00", "-73", "40", "1.2", "90", "90", "SYNTHETIC", "IMO1234567", "TEST", "70", "0", "12", "3", "1", "70", "A"]

def csv_text(rows, header=HEADER):
    stream = io.StringIO(newline="")
    writer = csv.writer(stream)
    writer.writerow(header)
    writer.writerows(rows)
    return stream.getvalue()


class TestRowValidation(unittest.TestCase):
    def test_valid_csv_is_versioned_and_conserves_receipts(self):
        report = val.inspect_csv(io.StringIO(csv_text([ROW])), "2024-01-02")
        self.assertEqual(report["row_count"], 1)
        self.assertEqual(report["header"], HEADER)
        self.assertTrue(report["schema_version"])
        self.assertTrue(report["parser_version"])
        self.assertEqual(report["row_disposition"], {"format_invalid": 0, "parsed": 1})
        self.assertEqual(report["receipt_disposition"], {"usable": 1, "unusable": 0})
        self.assertEqual(report["position_disposition"], {"usable": 1, "unusable": 0, "no_receipt": 0})
        self.assertEqual(report["fields"]["mmsi"]["valid"], 1)
        self.assertIn("source", report["utc_provenance"])

    def test_qc_keeps_bad_position_receipts_and_disjoint_field_bins(self):
        rows = [ROW.copy() for _ in range(6)]
        for row, value in zip(rows, ["", "bad", "181", "182", "NaN", "-73"]):
            row[2] = value
        rows[5][0] = "bad identity"
        rows[0][4] = "102.3"
        rows[1][4] = ""
        rows[2][4] = "unknown"
        report = val.inspect_csv(io.StringIO(csv_text(rows)), "2024-01-02")
        self.assertEqual(report["fields"]["longitude"], {
            "valid": 1, "missing": 1, "malformed": 1, "sentinel": 1,
            "invalid": 2, "format_unavailable": 0})
        self.assertEqual(report["fields"]["sog"]["missing"], 1)
        self.assertEqual(report["fields"]["sog"]["malformed"], 1)
        self.assertEqual(report["fields"]["sog"]["sentinel"], 1)
        self.assertEqual(report["row_disposition"], {"parsed": 6, "format_invalid": 0})
        self.assertEqual(report["receipt_disposition"], {"usable": 5, "unusable": 1})
        self.assertEqual(report["position_disposition"], {"usable": 0, "unusable": 5, "no_receipt": 1})
        for counts in report["fields"].values():
            self.assertEqual(sum(counts.values()), 6)
        # Resolved policy: the 2024 csv2 export uses blank=unavailable (measured),
        # the legacy in-band sentinels are a defensive flag, raw is never repaired.
        policy = report["sentinel_policy"]
        self.assertIn("measured absent", policy["interpretation"])
        self.assertIn("defensive flag", policy["interpretation"])
        self.assertNotIn("unconfirmed", policy["interpretation"])
        self.assertIn("gs05_source_convention_scan.json", policy["authority"])

    def test_export_null_convention_blank_is_missing_and_legacy_sentinel_still_flagged(self):
        # The resolved authority: in the real 2024 csv2 export an unavailable
        # sog/cog/heading is a BLANK (classified 'missing'); the legacy in-band
        # sentinels never occur but must still be flagged (not converted) if seen.
        self.assertEqual(val.classify("sog", ""), "missing")
        self.assertEqual(val.classify("cog", ""), "missing")
        self.assertEqual(val.classify("heading", ""), "missing")
        self.assertEqual(val.classify("sog", "102.3"), "sentinel")
        self.assertEqual(val.classify("cog", "360.0"), "sentinel")
        self.assertEqual(val.classify("heading", "511"), "sentinel")
        # A real in-domain value stays valid; raw strings are never repaired.
        self.assertEqual(val.classify("sog", "12.5"), "valid")
        self.assertEqual(val.classify("heading", "106"), "valid")

    def test_timestamp_syntax_calendar_and_source_day_are_explicit(self):
        values = ["2024-01-02 00:00:00", "2024-01-03 00:01:02",
                  "2024-02-30 00:00:00", "2024-01-02T00:00:00Z", "", "2024-1-02 00:00:00"]
        rows = [ROW.copy() for _ in values]
        for row, value in zip(rows, values):
            row[1] = value
        report = val.inspect_csv(io.StringIO(csv_text(rows)), "2024-01-02")
        self.assertEqual(report["fields"]["base_date_time"], {
            "valid": 2, "missing": 1, "malformed": 2, "invalid": 1,
            "sentinel": 0, "format_unavailable": 0})
        self.assertEqual(report["receipt_disposition"], {"usable": 2, "unusable": 4})
        self.assertEqual(report["time_coverage"], {
            "minimum_utc": "2024-01-02T00:00:00Z", "maximum_utc": "2024-01-03T00:01:02Z",
            "outside_source_date": 1, "valid_timestamps": 2})

    def test_numeric_lexical_tokens_are_not_silently_normalized(self):
        for value in [" 1", "1 ", "1_0", "١", " "]:
            with self.subTest(value=value):
                self.assertEqual(val.classify("sog", value), "malformed")
        self.assertEqual(val.classify("sog", "nan"), "invalid")
        self.assertEqual(val.classify("sog", "inf"), "invalid")
        self.assertEqual(val.classify("sog", "1e-2"), "valid")
        self.assertEqual(val.classify("status", "0"), "valid")
        self.assertEqual(val.classify("imo", "1234567"), "malformed")

    def test_parser_bounds_the_whole_record_not_just_individual_fields(self):
        text = csv_text([ROW]) + ("," * (2 << 20)) + "\n"
        with self.assertRaisesRegex(ValueError, "record.*limit"):
            val.inspect_csv(io.StringIO(text), "2024-01-02")
        # Quotes/newlines do not allow a record to evade the cap.
        text = csv_text([]) + ('"' + ('tiny\n' * (1 << 18)) + '",end\n')
        with self.assertRaises(ValueError):
            val.inspect_csv(io.StringIO(text), "2024-01-02")

    def test_parsed_qc_rows_are_not_format_rejections(self):
        missing_position = ROW.copy()
        missing_position[2] = ""
        report = val.inspect_csv(io.StringIO(csv_text([ROW, missing_position, ROW[:-1]])), "2024-01-02")
        self.assertEqual(report["row_disposition"], {"parsed": 2, "format_invalid": 1})
        self.assertEqual(report["qc_disposition"], {"no_flags": 1, "flagged": 1})
        self.assertEqual(report["receipt_disposition"]["usable"], 2)
        self.assertEqual(report["position_disposition"]["unusable"], 1)

    def test_physical_format_integrity_is_separate_from_row_qc(self):
        for text in ["", csv_text([ROW], header=HEADER[::-1]),
                     csv_text([ROW], header=[x.upper() for x in HEADER]),
                     csv_text([ROW]) + '"unterminated']:
            with self.subTest(text=text[:20]):
                with self.assertRaises(ValueError):
                    val.inspect_csv(io.StringIO(text), "2024-01-02")
        report = val.inspect_csv(io.StringIO(csv_text([ROW, ROW[:-1], ROW + ["extra"]])), "2024-01-02")
        self.assertEqual(report["row_disposition"], {"parsed": 1, "format_invalid": 2})
        self.assertFalse(report["format_valid"])
        self.assertEqual(report["receipt_disposition"], {"usable": 1, "unusable": 2})
        for counts in report["fields"].values():
            self.assertEqual(counts["format_unavailable"], 2)
            self.assertEqual(sum(counts.values()), 3)
        self.assertTrue(report["scan_complete"])

@unittest.skipUnless(shutil.which("zstd"), "external integration requires zstd")
class TestCompressedValidation(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "synthetic.csv.zst"

    def write_zstd(self, text):
        body = subprocess.run(["zstd", "-q", "-c", "--check"], input=text.encode(),
                              check=True, capture_output=True).stdout
        self.path.write_bytes(body)
        return body

    def test_full_decode_records_digest_and_decoder_status(self):
        import hashlib
        body = self.write_zstd(csv_text([ROW]))
        report = val.validate_file(self.path, "2024-01-02")
        self.assertEqual(report["sha256"], hashlib.sha256(body).hexdigest())
        self.assertEqual(report["local_bytes"], len(body))
        self.assertEqual(report["decoder_returncode"], 0)
        self.assertEqual(report["status"], "validated")
        self.assertEqual(report["row_count"], 1)

    def test_truncated_frames_and_same_size_corruption_fail_closed(self):
        body = self.write_zstd(csv_text([ROW]))
        corrupt = bytearray(body)
        corrupt[-1] ^= 1
        for payload in [body[:-1], bytes(corrupt), b"not zstd"]:
            with self.subTest(length=len(payload)):
                self.path.write_bytes(payload)
                with self.assertRaises(val.ValidationError) as caught:
                    val.validate_file(self.path, "2024-01-02")
                report = caught.exception.report
                self.assertEqual(report["status"], "failed")
                self.assertNotEqual(report["decoder_returncode"], 0)
                self.assertTrue(report["decoder_error"])
                self.assertFalse(report["scan_complete"])

    def test_format_rejection_and_missing_decoder_cannot_validate(self):
        # Unrecoverable corruption still fails the whole day closed.
        for text in [csv_text([ROW], HEADER[::-1]),
                     csv_text([ROW]) + '"broken', csv_text([])]:
            self.write_zstd(text)
            with self.assertRaises(val.ValidationError):
                val.validate_file(self.path, "2024-01-02")
        # GS-05 #22: a cleanly-framed wrong-width record is quarantined, not fatal.
        self.write_zstd(csv_text([ROW, ROW[:-1]]))
        report = val.validate_file(self.path, "2024-01-02")
        self.assertEqual(report["status"], "validated")
        self.assertEqual(report["structural_disposition"]["quarantine"], 1)
        self.assertFalse(report["format_valid"])
        self.write_zstd(csv_text([ROW]))
        with self.assertRaises(val.ValidationError) as caught:
            val.validate_file(self.path, "2024-01-02", decoder="/nonexistent/gs02-zstd")
        self.assertIn("decoder", str(caught.exception).lower())


if __name__ == "__main__":
    unittest.main()
