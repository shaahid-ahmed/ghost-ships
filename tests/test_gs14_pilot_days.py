"""GS-14 pilot-day preselection (PO rule on #15): seeded, data-free, write-once, checkable."""
from __future__ import annotations

import builtins
import calendar
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import gs14_pilot_days as pd  # noqa: E402

COMMITTED = ROOT / "docs/gs14_pilot_days_2024.json"


class TestSelection(unittest.TestCase):
    def test_one_day_inside_each_2024_month_and_february_keeps_its_reviewed_pilot(self):
        rec = pd.select(6513)
        self.assertEqual(list(rec["pilots"]), [f"2024-{m:02d}" for m in range(1, 13)])
        for month, p in rec["pilots"].items():
            self.assertTrue(p["day"].startswith(month + "-"), month)
            self.assertIn(p["day"], pd.month_days(month))
        self.assertEqual(rec["pilots"]["2024-02"]["day"], "2024-02-05")
        self.assertEqual(rec["pilots"]["2024-02"]["method"], "fixed")
        self.assertEqual({p["method"] for m, p in rec["pilots"].items() if m != "2024-02"}, {"seeded"})

    def test_deterministic_and_seed_dependent(self):
        self.assertEqual(pd.select(6513), pd.select(6513))
        a, b = pd.select(6513)["pilots"], pd.select(6514)["pilots"]
        self.assertNotEqual({m: p["day"] for m, p in a.items()}, {m: p["day"] for m, p in b.items()})

    def test_uses_every_day_of_a_month_including_the_last(self):
        hits = {pd.pick("2024-02", s) for s in range(2000)}
        self.assertEqual(hits, set(pd.month_days("2024-02")))  # leap day reachable
        self.assertEqual(len(pd.month_days("2024-02")), 29)

    def test_reads_no_files(self):
        with mock.patch.object(builtins, "open", side_effect=AssertionError("selection opened a file")):
            pd.select(6513)

    def test_bad_seeds_refused(self):
        for seed in (-1, 1.5, "6513", None, True):
            with self.subTest(seed=seed), self.assertRaises(ValueError):
                pd.select(seed)


class TestCheckAndWriteOnce(unittest.TestCase):
    def test_committed_selection_recomputes(self):
        self.assertEqual(pd.check(json.loads(COMMITTED.read_text())), [])

    def test_check_reports_edits(self):
        rec = pd.select(6513)
        cases = {
            "moved day": lambda r: r["pilots"]["2024-07"].update(day="2024-07-01"),
            "february changed": lambda r: r["pilots"]["2024-02"].update(day="2024-02-06"),
            "month dropped": lambda r: r["pilots"].pop("2024-11"),
            "extra month": lambda r: r["pilots"].update({"2025-01": {"day": "2025-01-01"}}),
            "rule changed": lambda r: r.update(rule="gs14-pilot-v2"),
            "seed removed": lambda r: r.pop("seed"),
        }
        for name, change in cases.items():
            with self.subTest(case=name):
                r = json.loads(json.dumps(rec))
                change(r)
                self.assertTrue(pd.check(r), name)

    def test_cli_writes_once_and_check_exit_codes(self):
        with tempfile.TemporaryDirectory() as d:
            out = Path(d) / "pilots.json"
            self.assertEqual(pd.main(["--seed", "6513", "--out", str(out)]), 0)
            with self.assertRaises(FileExistsError):
                pd.main(["--seed", "1", "--out", str(out)])
            self.assertEqual(json.loads(out.read_text()), pd.select(6513))
            self.assertEqual(pd.main(["--check", str(out)]), 0)
            bad = json.loads(out.read_text())
            bad["pilots"]["2024-03"]["day"] = "2024-03-01"
            out2 = Path(d) / "bad.json"
            out2.write_text(json.dumps(bad))
            self.assertEqual(pd.main(["--check", str(out2)]), 1)


if __name__ == "__main__":
    unittest.main()
