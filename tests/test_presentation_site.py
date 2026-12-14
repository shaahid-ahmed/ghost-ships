"""Public presentation build must publish only curated, labelled data."""

import importlib.util
import json
from pathlib import Path
import re
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location(
    "build_presentation_site", ROOT / "scripts" / "build_presentation_site.py"
)
assert SPEC is not None and SPEC.loader is not None
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class PresentationBuildTests(unittest.TestCase):
    def test_public_build_is_an_allowlist_with_no_vessel_identifiers(self):
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "site"
            MODULE.build(ROOT, output)
            files = {p.relative_to(output).as_posix() for p in output.rglob("*") if p.is_file()}
            self.assertEqual(files, {"index.html", "styles.css", "app.js", "data/status.json", "data/examples.json"})
            all_text = "\n".join(p.read_text() for p in output.rglob("*") if p.is_file())
            self.assertNotRegex(all_text, r"(?<!\d)\d{9}(?!\d)")
            self.assertNotIn("hdfs://", all_text)
            self.assertNotIn("silver/heard_at/date=", all_text)
            examples = json.loads((output / "data/examples.json").read_text())
            self.assertEqual(examples["provenance"], "SYNTHETIC_FIXTURE")
            self.assertEqual(len(examples["events"]), 4)
            self.assertTrue(all(e["participants"][0].startswith("Example vessel ") for e in examples["events"]))

    def test_status_is_derived_from_pinned_identifier_free_receipts(self):
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "site"
            MODULE.build(ROOT, output)
            status = json.loads((output / "data/status.json").read_text())
            self.assertEqual(status["year"], 2024)
            self.assertEqual(status["evaluation"], {"accepted_days": 29, "expected_days": 366, "state": "incomplete"})
            self.assertEqual(status["published_silver"], {"day": "2024-01-02", "positions_rows": 7292731})
            self.assertEqual(status["replay"]["scope"], "bounded partial-day file replay")
            self.assertEqual(status["replay"]["coverage"], "unknown")

    def test_inconsistent_completeness_receipt_fails_without_publishing(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "source"
            (root / "docs").mkdir(parents=True)
            (root / "dashboard" / "fixtures").mkdir(parents=True)
            (root / "presentation-site").mkdir()
            for name in ("gs14_completeness_2024.json", "gs05_publish_silver_day_run.json", "gs09_file_replay_seam_run.json"):
                (root / "docs" / name).write_bytes((ROOT / "docs" / name).read_bytes())
            (root / "dashboard" / "fixtures" / "example_events.synthetic.json").write_bytes(
                (ROOT / "dashboard" / "fixtures" / "example_events.synthetic.json").read_bytes()
            )
            for name in ("index.html", "styles.css", "app.js"):
                (root / "presentation-site" / name).write_text("placeholder")
            record = json.loads((root / "docs" / "gs14_completeness_2024.json").read_text())
            record["days_evaluated_once"] = 30
            (root / "docs" / "gs14_completeness_2024.json").write_text(json.dumps(record))
            output = Path(temp) / "public"
            with self.assertRaisesRegex(ValueError, "evaluation count"):
                MODULE.build(root, output)
            self.assertFalse(output.exists())

    def test_identifier_accidentally_added_to_frontend_fails_before_publishing(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "source"
            (root / "docs").mkdir(parents=True)
            (root / "dashboard" / "fixtures").mkdir(parents=True)
            (root / "presentation-site").mkdir()
            for name in ("gs14_completeness_2024.json", "gs05_publish_silver_day_run.json", "gs09_file_replay_seam_run.json"):
                (root / "docs" / name).write_bytes((ROOT / "docs" / name).read_bytes())
            (root / "dashboard" / "fixtures" / "example_events.synthetic.json").write_bytes(
                (ROOT / "dashboard" / "fixtures" / "example_events.synthetic.json").read_bytes()
            )
            for name in ("index.html", "styles.css", "app.js"):
                (root / "presentation-site" / name).write_bytes((ROOT / "presentation-site" / name).read_bytes())
            (root / "presentation-site" / "index.html").write_text(
                (root / "presentation-site" / "index.html").read_text() + "<!-- 367990004 -->"
            )
            output = Path(temp) / "public"
            with self.assertRaisesRegex(ValueError, "identifier or private"):
                MODULE.build(root, output)
            self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
