"""GS-05 bounded in-memory bronze/receipt/position contract tests."""
import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.ingest.validation import HEADER  # noqa: E402 - local src path above
from ghost_ships.lake.bronze import adapt_row  # noqa: E402

DAY = "2024-01-02"
SHA = "a" * 64
SNAPSHOT = "b" * 64
FILE = f"ais-{DAY}.csv.zst"


def evidence(ordinal, **updates):
    raw: dict[str, str] = {k: "" for k in HEADER}
    raw.update(mmsi="368219290", base_date_time=f"{DAY} 00:00:00",
               longitude="-94.8712", latitude="29.37603", sog="0.0", transceiver="A")
    raw.update(updates)
    return adapt_row([raw[k] for k in HEADER], source_date=DAY,
                     source_sha256=SHA, ordinal=ordinal)


class TestLakeViews(unittest.TestCase):
    def test_bad_coordinate_receipt_survives_but_position_is_excluded(self):
        from ghost_ships.lake.views import project_evidence
        result = project_evidence([evidence(1), evidence(2, longitude="181.0")],
                                  source_date=DAY, source_sha256=SHA,
                                  source_file=FILE, source_snapshot=SNAPSHOT, max_records=3)
        self.assertEqual(result["counts"], {"raw": 2, "bronze": 2, "quarantine": 0,
                                            "heard_at": 2, "positions": 1})
        self.assertEqual(len(result["heard_at"]), 2)
        self.assertEqual(len(result["positions"]), 1)
        self.assertEqual(result["heard_at"][1]["mmsi"], "368219290")
        self.assertEqual(result["heard_at"][1]["event_time_utc"], f"{DAY}T00:00:00Z")
        self.assertIsNone(result["heard_at"][1]["longitude"])
        self.assertFalse(result["heard_at"][1]["has_valid_position"])
        self.assertIn("longitude:sentinel", result["heard_at"][1]["qc_flags"])
        self.assertEqual(result["positions"][0]["source_row_key"],
                         result["bronze"][0]["source_row_key"])

    def test_exact_duplicates_keep_physical_rows_and_count_multiplicity(self):
        from ghost_ships.lake.views import project_evidence
        result = project_evidence([evidence(1), evidence(2)], source_date=DAY,
                                  source_sha256=SHA, source_file=FILE,
                                  source_snapshot=SNAPSHOT, max_records=2)
        self.assertEqual(len({r["source_row_key"] for r in result["bronze"]}), 2)
        self.assertEqual([r["duplicate_multiplicity"] for r in result["heard_at"]], [2, 2])
        self.assertEqual([r["duplicate_multiplicity"] for r in result["positions"]], [2, 2])
        self.assertFalse(any(r["same_time_conflict"] for r in result["positions"]))

    def test_contradictory_same_time_positions_mark_every_receipt_ambiguous(self):
        from ghost_ships.lake.views import project_evidence
        result = project_evidence([
            evidence(1), evidence(2), evidence(3, longitude="-93.0"),
            evidence(4, longitude="181.0")],
            source_date=DAY, source_sha256=SHA, source_file=FILE,
            source_snapshot=SNAPSHOT, max_records=4)
        self.assertEqual(result["counts"], {"raw": 4, "bronze": 4, "quarantine": 0,
                                            "heard_at": 4, "positions": 3})
        self.assertEqual([r["duplicate_multiplicity"] for r in result["heard_at"]], [2, 2, 1, 1])
        self.assertTrue(all(r["same_time_conflict"] for r in result["heard_at"]))
        self.assertTrue(all(r["same_time_conflict"] for r in result["positions"]))
        self.assertIsNone(result["heard_at"][3]["longitude"])
        self.assertEqual(len({r["source_row_key"] for r in result["bronze"]}), 4)

    def test_source_identity_mismatch_is_rejected_instead_of_relabelled(self):
        from ghost_ships.lake.views import project_evidence
        for overrides in ({"source_sha256": "c" * 64},
                          {"source_date": "2024-01-03"},
                          {"source_file": "ais-2024-01-03.csv.zst"}):
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                project_evidence([evidence(1)],
                                 source_date=overrides.get("source_date", DAY),
                                 source_sha256=overrides.get("source_sha256", SHA),
                                 source_file=overrides.get("source_file", FILE),
                                 source_snapshot=SNAPSHOT, max_records=1)

    def test_duplicate_physical_source_key_fails_closed(self):
        from ghost_ships.lake.views import project_evidence
        with self.assertRaisesRegex(ValueError, "duplicate source_row_key"):
            project_evidence([evidence(1), evidence(1)], source_date=DAY,
                             source_sha256=SHA, source_file=FILE,
                             source_snapshot=SNAPSHOT, max_records=2)

    def test_heard_at_contract_has_stable_columns_and_no_h3(self):
        from ghost_ships.lake.views import HEARD_AT_FIELDS, project_evidence
        result = project_evidence([evidence(1)], source_date=DAY, source_sha256=SHA,
                                  source_file=FILE, source_snapshot=SNAPSHOT, max_records=1)
        self.assertEqual(tuple(result["heard_at"][0]), HEARD_AT_FIELDS)
        self.assertNotIn("h3_cell", result["heard_at"][0])
        self.assertEqual(result["heard_at"][0]["schema_version"], result["bronze"][0]["schema_version"])

    def test_quarantine_conservation_without_invented_receipt(self):
        from ghost_ships.lake.views import project_evidence
        bad = adapt_row(["bad", "width"], source_date=DAY, source_sha256=SHA, ordinal=2)
        result = project_evidence([evidence(1), bad], source_date=DAY,
                                  source_sha256=SHA, source_file=FILE,
                                  source_snapshot=SNAPSHOT, max_records=2)
        self.assertEqual(result["counts"], {"raw": 2, "bronze": 1, "quarantine": 1,
                                            "heard_at": 1, "positions": 1})
        self.assertEqual(result["quarantine"][0]["raw_fields"], ["bad", "width"])
        self.assertIsNone(result["quarantine"][0]["heard_at"])

    def test_budget_overflow_returns_no_partial_projection(self):
        from ghost_ships.lake.views import project_evidence
        with self.assertRaisesRegex(ValueError, "max_records"):
            project_evidence(iter([evidence(1), evidence(2)]), source_date=DAY,
                             source_sha256=SHA, source_file=FILE,
                             source_snapshot=SNAPSHOT, max_records=1)

    def test_late_broken_csv_fails_before_projection(self):
        import csv
        import io
        from ghost_ships.lake.bronze import iter_evidence
        from ghost_ships.lake.views import project_evidence
        buf = io.StringIO(newline="")
        writer = csv.writer(buf)
        writer.writerow(HEADER)
        writer.writerow([evidence(1)["raw"][k] for k in HEADER])
        buf.write('"unterminated\n')
        rows = iter_evidence(io.StringIO(buf.getvalue()), source_date=DAY, source_sha256=SHA)
        with self.assertRaisesRegex(ValueError, "CSV syntax"):
            project_evidence(rows, source_date=DAY, source_sha256=SHA,
                             source_file=FILE, source_snapshot=SNAPSHOT, max_records=3)

    def test_source_day_must_use_canonical_iso_even_when_no_rows(self):
        from ghost_ships.lake.views import project_evidence
        with self.assertRaisesRegex(ValueError, "canonical"):
            project_evidence([], source_date="20240102", source_sha256=SHA,
                             source_file="ais-20240102.csv.zst",
                             source_snapshot=SNAPSHOT, max_records=1)

    def test_derived_fields_must_agree_with_frozen_raw_columns(self):
        from ghost_ships.lake.views import project_evidence
        edits = (
            ("sentinel_position", lambda r: r.__setitem__("position", (-94.8712, 29.37603))),
            ("mmsi", lambda r: r["raw"].__setitem__("mmsi", "bad")),
            ("heard_at", lambda r: r.__setitem__("heard_at", "2024-01-02T01:00:00Z")),
            ("qc_flags", lambda r: r.__setitem__("qc_flags", [])),
            ("schema_version", lambda r: r.__setitem__("schema_version", "forged")),
        )
        for name, edit in edits:
            row = evidence(1, longitude="181.0")
            edit(row)
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "adapted row"):
                project_evidence([row], source_date=DAY, source_sha256=SHA,
                                 source_file=FILE, source_snapshot=SNAPSHOT,
                                 max_records=1)

    def test_iterator_cannot_mutate_staged_row_after_yield(self):
        from ghost_ships.lake.views import project_evidence
        def records():
            row = evidence(1, longitude="181.0")
            yield row
            row["position"] = (-94.8712, 29.37603)
            row["raw"]["mmsi"] = "bad"
        result = project_evidence(records(), source_date=DAY, source_sha256=SHA,
                                  source_file=FILE, source_snapshot=SNAPSHOT, max_records=1)
        self.assertEqual(result["counts"]["positions"], 0)
        self.assertEqual(result["heard_at"][0]["mmsi"], "368219290")


if __name__ == "__main__":
    unittest.main()
