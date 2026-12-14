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


def _strings(value):
    if isinstance(value, str):
        return [value]
    if isinstance(value, dict):
        return [x for v in value.values() for x in _strings(v)]
    if isinstance(value, list):
        return [x for v in value for x in _strings(v)]
    return []


class PresentationBuildTests(unittest.TestCase):
    def test_public_overview_is_the_real_receipt_page_without_private_data(self):
        import sys
        sys.path.insert(0, str(ROOT / "src"))
        from ghost_ships.ui import demo_u4
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "site"
            MODULE.build(ROOT, output)
            page = (output / "overview/index.html").read_text()
            self.assertEqual(page, (ROOT / "dashboard/u4_demo.html").read_text())
            data = json.loads((output / "overview/data/u4_demo.json").read_text())
            self.assertIs(data["public"], True)
            local = json.loads(json.dumps(demo_u4.build(ROOT)))
            self.assertEqual({k: v for k, v in data.items() if k != "public"}, local)
            names = {p.name for p in output.rglob("*")}
            for private in ("u1_snapshot.json", "u2_close_pairs.json", "u2_review_bundle.json", "u3_replay.json", "maplibre-gl.js"):
                self.assertNotIn(private, names)
            self.assertIn('href="overview/"', (output / "index.html").read_text())

    def test_public_build_is_an_allowlist_with_no_vessel_identifiers(self):
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "site"
            MODULE.build(ROOT, output)
            files = {p.relative_to(output).as_posix() for p in output.rglob("*") if p.is_file()}
            self.assertEqual(files, {"index.html", "styles.css", "app.js", "data/status.json", "data/examples.json",
                                     "overview/index.html", "overview/data/u4_demo.json"})
            overview = output / "overview/data/u4_demo.json"
            all_text = "\n".join(p.read_text() for p in output.rglob("*") if p.is_file() and p != overview)
            self.assertNotRegex(all_text, r"(?<!\d)\d{9}(?!\d)")
            # Receipt counts are integers (e.g. 425,692,758 positions); every *string* stays identifier-free.
            strings = _strings(json.loads(overview.read_text()))
            self.assertFalse([v for v in strings if re.search(r"(?<![0-9A-Za-z])\d{9}(?![0-9A-Za-z])", v)])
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
