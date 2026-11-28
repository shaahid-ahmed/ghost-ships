"""GS-05 evidence-preserving bronze reference semantics (stdlib, no Spark required)."""
import io
import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.ingest.validation import HEADER
from ghost_ships.lake.bronze import adapt_row, iter_evidence, position_view, stable_row_key


class BronzeEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.raw = dict.fromkeys(HEADER, "")
        self.raw.update(mmsi="368219290", base_date_time="2024-01-02 00:00:00",
                        longitude="-94.8712", latitude="29.37603", sog="0.0",
                        transceiver="A")

    def adapt(self, fields=None, ordinal=1):
        return adapt_row(fields or [self.raw[k] for k in HEADER],
                         source_date="2024-01-02", source_sha256="a" * 64,
                         ordinal=ordinal)

    def test_bad_coordinates_preserve_receipt_and_raw_evidence(self):
        self.raw["longitude"] = "181.0"
        out = self.adapt()
        self.assertEqual(out["disposition"], "bronze")
        self.assertIsNotNone(out["heard_at"])
        self.assertIsNone(out["position"])
        self.assertEqual(out["raw"]["longitude"], "181.0")
        self.assertIn("longitude:sentinel", out["qc_flags"])

    def test_invalid_width_is_quarantined_without_invented_receipt(self):
        out = self.adapt(["broken", "row"])
        self.assertEqual(out["disposition"], "quarantine")
        self.assertEqual(out["reason"], "wrong_field_count")
        self.assertEqual(out["raw_fields"], ["broken", "row"])
        self.assertIsNone(out["heard_at"])

    def test_same_mmsi_and_timestamp_but_different_positions_are_distinct_evidence(self):
        first = self.adapt(ordinal=1)
        self.raw["longitude"] = "-94.0"
        second = self.adapt(ordinal=2)
        self.assertEqual(first["heard_at"], second["heard_at"])
        self.assertNotEqual(first["source_row_key"], second["source_row_key"])
        self.assertNotEqual(first["raw"], second["raw"])

    def test_identical_duplicate_rows_keep_separate_source_keys(self):
        first, second = self.adapt(ordinal=1), self.adapt(ordinal=2)
        self.assertEqual(first["raw"], second["raw"])
        self.assertNotEqual(first["source_row_key"], second["source_row_key"])

    def test_key_stable_across_reruns_and_checked_source_identity(self):
        self.assertEqual(self.adapt()["source_row_key"], self.adapt()["source_row_key"])
        with self.assertRaisesRegex(ValueError, "sha256"):
            stable_row_key("not-a-hash", 1)
        with self.assertRaisesRegex(ValueError, "ordinal"):
            stable_row_key("a" * 64, 0)

    def test_invalid_timestamp_or_mmsi_quarantined_with_reason(self):
        self.raw["base_date_time"] = "2024-02-30 00:00:00"
        out = self.adapt()
        self.assertEqual(out["reason"], "unusable_receipt")
        self.assertIsNone(out["heard_at"])
        self.assertEqual(out["raw"]["base_date_time"], "2024-02-30 00:00:00")

    def test_outside_date_is_quarantined_not_silently_repartitioned(self):
        self.raw["base_date_time"] = "2024-01-03 00:00:00"
        out = self.adapt()
        self.assertEqual(out["reason"], "outside_source_date")
        self.assertEqual(out["raw"]["base_date_time"], "2024-01-03 00:00:00")

    def test_blank_optional_fields_do_not_make_receipt_disappear(self):
        out = self.adapt()
        self.assertEqual(out["disposition"], "bronze")
        self.assertEqual(out["position"], (-94.8712, 29.37603))
        self.assertIn("heading:missing", out["qc_flags"])

    def test_stream_conserves_rows_and_keeps_bad_coordinates_heard(self):
        import csv
        buf = io.StringIO(newline="")
        writer = csv.writer(buf)
        writer.writerow(HEADER)
        writer.writerow([self.raw[k] for k in HEADER])
        self.raw["latitude"] = "91.0"
        writer.writerow([self.raw[k] for k in HEADER])
        writer.writerow(["bad", "width"])
        records = list(iter_evidence(io.StringIO(buf.getvalue(), newline=""),
                                     source_date="2024-01-02", source_sha256="a" * 64))
        self.assertEqual(len(records), 3)
        self.assertEqual([r["disposition"] for r in records],
                         ["bronze", "bronze", "quarantine"])
        self.assertEqual(sum(r["heard_at"] is not None for r in records), 2)
        self.assertEqual(sum(r["position"] is not None for r in records), 1)
        self.assertEqual(len({r["source_row_key"] for r in records}), 3)

    def test_bad_csv_syntax_fails_closed_not_a_published_quarantine_row(self):
        bad = ",".join(HEADER) + "\n\"unterminated\n"
        with self.assertRaisesRegex(ValueError, "CSV syntax"):
            list(iter_evidence(io.StringIO(bad), source_date="2024-01-02",
                               source_sha256="a" * 64))

    def test_silver_position_handoff_is_valid_only_and_has_no_h3_column(self):
        record = position_view(self.adapt(), source_snapshot="b" * 64,
                               source_file="ais-2024-01-02.csv.zst",
                               same_time_conflict=False, duplicate_multiplicity=1)
        self.assertEqual(set(record), {
            "date", "source_date", "source_file", "source_sha256", "source_row_key",
            "source_snapshot", "mmsi", "event_time_utc", "longitude", "latitude",
            "sog_knots", "qc_flags", "same_time_conflict", "duplicate_multiplicity",
            "schema_version",
        })
        self.assertEqual(record["date"], "2024-01-02")
        self.assertEqual(record["event_time_utc"], "2024-01-02T00:00:00Z")
        self.assertEqual(record["sog_knots"], 0.0)
        self.assertEqual(record["duplicate_multiplicity"], 1)
        self.assertNotIn("h3_cell", record)

    def test_invalid_position_keeps_receipt_but_is_absent_from_positions(self):
        self.raw["longitude"] = "181.0"
        evidence = self.adapt()
        self.assertIsNotNone(evidence["heard_at"])
        self.assertIsNone(position_view(evidence, source_snapshot="b" * 64,
                                        source_file="ais-2024-01-02.csv.zst",
                                        same_time_conflict=False, duplicate_multiplicity=1))

    def test_conflicting_fix_is_retained_and_missing_speed_is_null(self):
        self.raw["sog"] = ""
        record = position_view(self.adapt(), source_snapshot="b" * 64,
                               source_file="ais-2024-01-02.csv.zst",
                               same_time_conflict=True, duplicate_multiplicity=2)
        self.assertTrue(record["same_time_conflict"])
        self.assertIsNone(record["sog_knots"])
        self.assertIn("sog:missing", record["qc_flags"])

    def test_silver_position_refuses_unverified_snapshot_or_implicit_conflict(self):
        row = self.adapt()
        for snapshot, conflict, multiplicity in ((None, False, 1), ("b" * 64, None, 1),
                                                 ("b" * 64, False, 0)):
            with self.subTest(snapshot=snapshot, conflict=conflict, multiplicity=multiplicity):
                with self.assertRaises(ValueError):
                    position_view(row, source_snapshot=snapshot,
                                  source_file="ais-2024-01-02.csv.zst",
                                  same_time_conflict=conflict,
                                  duplicate_multiplicity=multiplicity)


if __name__ == "__main__":
    unittest.main()
