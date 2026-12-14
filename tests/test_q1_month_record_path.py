"""q1_month.py report --write-doc: one record file per month, never the reviewed February record.

PO review on #113 (2026-12-14): `--write-doc` wrote every month to the single constant
docs/q1_month_run.json, so a March report would have replaced the reviewed February record (the only
accepted run in docs/gs14_completeness_2024.json). Each month now gets docs/q1_month_run_<month>.json,
written once, and a path that holds another month is refused. docs/q1_month_run.json stays February's.
"""
from __future__ import annotations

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
sys.path.insert(0, str(ROOT / "tests"))

import q1_month as qm  # noqa: E402
from test_q1_month import month_evidence, tiny_month_run  # noqa: E402

FEB_RECORD = '{"month": "2024-02", "status": "passed", "ok": true}\n'


def passed(month: str) -> dict:
    return {"ok": True, "status": "passed", "month": month,
            "receipt": {"spec_file": f"docs/q1_month_spec_{month}.json", "spec_sha256": "s" * 64}}


class TestMonthRecordPath(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.docs = self.tmp / "docs"
        self.docs.mkdir()
        self.feb = self.docs / "q1_month_run.json"  # the reviewed February record
        self.feb.write_text(FEB_RECORD)
        self.spec = self.tmp / "spec.json"
        self.spec.write_bytes(b'{"spec": "march"}\n')

    def write(self, rep, spec=None):
        with mock.patch.object(qm, "DOC", self.feb), mock.patch.object(qm, "ROOT", self.tmp):
            return qm.write_month_doc(rep, spec or self.spec)

    def test_a_new_month_gets_its_own_record_and_february_is_untouched(self):
        self.assertIsNone(self.write(passed("2024-03")))
        record = json.loads((self.docs / "q1_month_run_2024-03.json").read_text())
        self.assertEqual((record["month"], record["status"]), ("2024-03", "passed"))
        self.assertEqual((self.docs / "q1_month_spec_2024-03.json").read_bytes(), self.spec.read_bytes())
        self.assertEqual(self.feb.read_text(), FEB_RECORD)
        self.assertEqual(qm.month_record_path("2024-04"), qm.ROOT / "docs/q1_month_run_2024-04.json")

    def test_the_month_of_the_reviewed_record_is_refused(self):
        why = self.write(passed("2024-02"))
        self.assertIn("already has its reviewed record", why)
        self.assertEqual(sorted(p.name for p in self.docs.iterdir()), ["q1_month_run.json"])
        self.assertEqual(self.feb.read_text(), FEB_RECORD)

    def test_never_overwrites_and_never_holds_two_months(self):
        target = self.docs / "q1_month_run_2024-03.json"
        cases = {"same month exists": ('{"month": "2024-03"}\n', "refusing to overwrite"),
                 "another month there": ('{"month": "2024-04"}\n', "holds month '2024-04'"),
                 "unreadable record there": ("{not json", "refusing to overwrite")}
        for name, (existing, why) in cases.items():
            with self.subTest(name):
                target.write_text(existing)
                got = self.write(passed("2024-03"))
                self.assertIsNotNone(got)
                self.assertIn(why, got)
                self.assertEqual(target.read_text(), existing)
                self.assertFalse((self.docs / "q1_month_spec_2024-03.json").exists())

    def test_an_existing_different_spec_is_refused_an_identical_one_kept(self):
        spec_target = self.docs / "q1_month_spec_2024-03.json"
        spec_target.write_bytes(b'{"spec": "other"}\n')
        self.assertIn("different bytes", self.write(passed("2024-03")))
        self.assertFalse((self.docs / "q1_month_run_2024-03.json").exists())
        self.assertEqual(spec_target.read_bytes(), b'{"spec": "other"}\n')
        spec_target.write_bytes(self.spec.read_bytes())
        self.assertIsNone(self.write(passed("2024-03")))
        self.assertTrue((self.docs / "q1_month_run_2024-03.json").exists())
        self.assertEqual(spec_target.read_bytes(), self.spec.read_bytes())

    def test_only_a_passed_report_is_written(self):
        for status in ("incomplete", "failed"):
            with self.subTest(status):
                why = self.write(dict(passed("2024-03"), ok=False, status=status))
                self.assertIn(f"status {status}", why)
                self.assertEqual(sorted(p.name for p in self.docs.iterdir()), ["q1_month_run.json"])

    def test_bad_months_are_refused(self):
        for month in ("2024-3", "2024-13", "2024-03x", "../x", "2024-03/../../etc", "", None):
            with self.subTest(month=month):
                rep = passed(month) if isinstance(month, str) else dict(passed("2024-03"), month=month)
                self.assertIn("bad month", self.write(rep))
                self.assertEqual(sorted(p.name for p in self.docs.iterdir()), ["q1_month_run.json"])

    def test_an_unreadable_reviewed_record_stops_the_write(self):
        self.feb.write_text("{not json")
        self.assertIn("cannot read the reviewed record", self.write(passed("2024-03")))
        self.assertEqual(sorted(p.name for p in self.docs.iterdir()), ["q1_month_run.json"])

    def test_the_receipt_must_name_the_months_spec(self):
        rep = passed("2024-03")
        rep["receipt"]["spec_file"] = "docs/q1_month_spec_2024-02.json"
        self.assertIn("does not name docs/q1_month_spec_2024-03.json", self.write(rep))
        self.assertEqual(sorted(p.name for p in self.docs.iterdir()), ["q1_month_run.json"])

    def test_a_failed_record_write_keeps_an_identical_spec_that_was_already_there(self):
        spec_target = self.docs / "q1_month_spec_2024-03.json"
        spec_target.write_bytes(self.spec.read_bytes())
        before = spec_target.stat().st_mtime_ns
        target = (self.docs / "q1_month_run_2024-03.json").resolve()
        real_open = open

        def failing_open(path, *a, **k):
            if Path(path).resolve() == target:
                raise OSError("disk full")
            if Path(path).resolve() == spec_target.resolve() and a and ("w" in a[0] or "x" in a[0]):
                raise AssertionError("the existing identical spec must not be rewritten")
            return real_open(path, *a, **k)

        with mock.patch("builtins.open", side_effect=failing_open):
            with self.assertRaises(OSError):
                self.write(passed("2024-03"))
        self.assertEqual(spec_target.read_bytes(), self.spec.read_bytes())
        self.assertEqual(spec_target.stat().st_mtime_ns, before)
        self.assertFalse(target.exists())

    def test_write_once_even_if_the_record_appears_after_the_check(self):
        target = self.docs / "q1_month_run_2024-03.json"
        target.write_text('{"month": "2024-03", "first": true}\n')
        real_exists = Path.exists

        def racing_exists(path, *a, **k):  # the record is created between the check and the write
            return False if path.name == target.name else real_exists(path, *a, **k)

        with mock.patch.object(Path, "exists", racing_exists):
            with self.assertRaises(FileExistsError):
                self.write(passed("2024-03"))
        self.assertEqual(target.read_text(), '{"month": "2024-03", "first": true}\n')
        self.assertFalse((self.docs / "q1_month_spec_2024-03.json").exists())

    def test_a_failed_record_write_leaves_no_spec_behind(self):
        target = (self.docs / "q1_month_run_2024-03.json").resolve()
        real_open = open

        def failing_open(path, *a, **k):
            if Path(path).resolve() == target:
                raise OSError("disk full")
            return real_open(path, *a, **k)

        with mock.patch("builtins.open", side_effect=failing_open):
            with self.assertRaises(OSError):
                self.write(passed("2024-03"))
        self.assertEqual(sorted(p.name for p in self.docs.iterdir()), ["q1_month_run.json"])


class TestWriteDocCli(unittest.TestCase):
    """The CLI's --write-doc goes through the per-month path; a refusal exits 2 and writes nothing."""

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.spec_path, events, yarn, runner, _ = tiny_month_run(self.tmp)  # a February tiny run
        self.pilot, self.status = month_evidence(self.tmp, json.loads(self.spec_path.read_text()))
        (self.tmp / "e.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))
        (self.tmp / "y.json").write_text(json.dumps(yarn))
        (self.tmp / "r.json").write_text(json.dumps(runner))
        self.docs = self.tmp / "docs"
        self.docs.mkdir()

    def run_cli(self, feb_record):
        argv = ["report", "--spec", str(self.spec_path), "--events", str(self.tmp / "e.jsonl"),
                "--summary", str(self.tmp / "y.json"), "--runner", str(self.tmp / "r.json"),
                "--pilot-run", str(self.pilot), "--application-status", str(self.status),
                "--pilot-days", str(ROOT / "docs/gs14_pilot_days_2024.json"), "--write-doc"]
        with mock.patch.object(qm, "DOC", feb_record), mock.patch.object(qm, "ROOT", self.tmp), \
                mock.patch("sys.stdout", io.StringIO()), mock.patch("sys.stderr", io.StringIO()) as err:
            return qm.main(argv), err.getvalue()

    def test_write_doc_never_replaces_the_reviewed_record(self):
        feb = self.docs / "q1_month_run.json"
        feb.write_text(FEB_RECORD)
        code, err = self.run_cli(feb)
        self.assertEqual(code, 2, err)
        self.assertIn("already has its reviewed record", err)
        self.assertEqual(feb.read_text(), FEB_RECORD)
        self.assertEqual(sorted(p.name for p in self.docs.iterdir()), ["q1_month_run.json"])

    def test_write_doc_writes_the_months_own_file(self):
        feb = self.docs / "q1_month_run.json"  # absent here: no reviewed record for this month yet
        code, err = self.run_cli(feb)
        self.assertEqual(code, 0, err)
        self.assertFalse(feb.exists())
        self.assertEqual(json.loads((self.docs / "q1_month_run_2024-02.json").read_text())["status"], "passed")
        self.assertEqual((self.docs / "q1_month_spec_2024-02.json").read_bytes(), self.spec_path.read_bytes())


if __name__ == "__main__":
    unittest.main()
