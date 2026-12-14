"""q1_pilot_run.py --write-doc: one summary file per month, never the reviewed February pilot summary.

PO note on #117 (2026-12-14): `--write-doc` wrote every pilot to the single file
docs/q1_pilot_summary.json, which holds February's reviewed pilot (2024-02-05, the U1 snapshot's
trusted summary). A March pilot would have replaced it. Each month now writes
docs/q1_pilot_summary_<month>.json, write-once, and never for the month the reviewed file records.
"""
from __future__ import annotations

import copy
import io
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

import q1_pilot_run as qp  # noqa: E402

REVIEWED = json.loads((ROOT / "docs/q1_pilot_summary.json").read_text())


def summary(eval_date: str) -> dict:
    doc = copy.deepcopy(REVIEWED)
    doc["scope"]["eval_date"] = eval_date
    return doc


class TestPilotSummaryPath(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.docs = self.tmp / "docs"
        self.docs.mkdir()
        self.reviewed = self.docs / "q1_pilot_summary.json"
        self.reviewed_text = json.dumps(REVIEWED, indent=2, sort_keys=True) + "\n"
        self.reviewed.write_text(self.reviewed_text)

    def write(self, doc):
        with mock.patch.object(qp, "ROOT", self.tmp):
            return qp.write_pilot_doc(doc)

    def names(self):
        return sorted(p.name for p in self.docs.iterdir())

    def test_a_new_month_gets_its_own_summary_and_february_is_untouched(self):
        self.assertIsNone(self.write(summary("2024-05-09")))
        out = json.loads((self.docs / "q1_pilot_summary_2024-05.json").read_text())
        self.assertEqual(out["scope"]["eval_date"], "2024-05-09")
        self.assertNotIn("run_dir", out)
        self.assertEqual(self.reviewed.read_text(), self.reviewed_text)
        self.assertEqual(qp.pilot_summary_path("2024-06"), qp.ROOT / "docs/q1_pilot_summary_2024-06.json")

    def test_run_dir_is_never_written(self):
        doc = dict(summary("2024-05-09"), run_dir="/private/data/gold/q1_pilot/run-x")
        self.assertIsNone(self.write(doc))
        self.assertNotIn("run_dir", json.loads((self.docs / "q1_pilot_summary_2024-05.json").read_text()))

    def test_the_month_of_the_reviewed_summary_is_refused(self):
        for day in ("2024-02-05", "2024-02-12"):
            with self.subTest(day=day):
                self.assertIn("already has its reviewed pilot summary", self.write(summary(day)))
                self.assertEqual(self.names(), ["q1_pilot_summary.json"])
                self.assertEqual(self.reviewed.read_text(), self.reviewed_text)

    def test_an_unreadable_reviewed_summary_stops_the_write(self):
        self.reviewed.write_text("{not json")
        self.assertIn("cannot read the reviewed pilot summary", self.write(summary("2024-05-09")))
        self.assertEqual(self.names(), ["q1_pilot_summary.json"])

    def test_never_overwrites(self):
        target = self.docs / "q1_pilot_summary_2024-05.json"
        target.write_text('{"first": true}\n')
        self.assertIn("refusing to overwrite", self.write(summary("2024-05-09")))
        self.assertEqual(target.read_text(), '{"first": true}\n')

    def test_write_once_even_if_the_file_appears_after_the_check(self):
        target = self.docs / "q1_pilot_summary_2024-05.json"
        target.write_text('{"first": true}\n')
        real_exists = Path.exists

        def racing_exists(path, *a, **k):
            return False if path.name == target.name else real_exists(path, *a, **k)

        with mock.patch.object(Path, "exists", racing_exists):
            with self.assertRaises(FileExistsError):
                self.write(summary("2024-05-09"))
        self.assertEqual(target.read_text(), '{"first": true}\n')

    def test_bad_eval_dates_are_refused(self):
        for day in ("2024-5-09", "2024-13-01", "2024-02-30", "../x", "", None):
            with self.subTest(day=day):
                doc = summary("2024-05-09")
                doc["scope"]["eval_date"] = day
                self.assertIn("bad evaluation date", self.write(doc))
                self.assertEqual(self.names(), ["q1_pilot_summary.json"])
        doc = summary("2024-05-09")
        del doc["scope"]
        self.assertIn("bad evaluation date", self.write(doc))


class TestWriteDocCli(unittest.TestCase):
    """--from-run --write-doc goes through the per-month path; a refusal exits 2."""

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        (self.tmp / "docs").mkdir()
        (self.tmp / "configs").mkdir()
        shutil.copy(ROOT / "configs/config.yaml", self.tmp / "configs/config.yaml")
        self.reviewed = self.tmp / "docs/q1_pilot_summary.json"
        self.reviewed.write_text(json.dumps(REVIEWED, indent=2, sort_keys=True) + "\n")
        self.run_dir = self.tmp / "run"
        self.run_dir.mkdir()
        (self.run_dir / "events.jsonl").write_text("")

    def run_cli(self, eval_date):
        doc = dict(summary(eval_date), run_dir=str(self.run_dir))
        (self.run_dir / "summary.json").write_text(json.dumps(doc))
        with mock.patch.object(qp, "ROOT", self.tmp), mock.patch("sys.stdout", io.StringIO()), \
                mock.patch("sys.stderr", io.StringIO()) as err:
            return qp.main(["--from-run", str(self.run_dir), "--write-doc"]), err.getvalue()

    def test_from_run_write_doc_never_replaces_the_reviewed_summary(self):
        before = self.reviewed.read_text()
        code, err = self.run_cli("2024-02-05")
        self.assertEqual(code, 2, err)
        self.assertIn("already has its reviewed pilot summary", err)
        self.assertEqual(self.reviewed.read_text(), before)

    def test_from_run_write_doc_writes_the_months_own_file(self):
        code, err = self.run_cli("2024-05-09")
        self.assertEqual(code, 0, err)
        out = json.loads((self.tmp / "docs/q1_pilot_summary_2024-05.json").read_text())
        self.assertEqual(out["scope"]["eval_date"], "2024-05-09")
        self.assertNotIn("run_dir", out)


if __name__ == "__main__":
    unittest.main()
