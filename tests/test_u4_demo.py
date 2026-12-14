"""GS-17 U4 bounded demo: every on-screen number is read from a committed receipt."""
import copy
import hashlib
import json
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.ui import demo_u4 as u4  # noqa: E402

PAGE = ROOT / "dashboard" / "u4_demo.html"


def _get(doc, path):
    for part in path.split("."):
        doc = doc[part]
    return doc


def _docs_copy(tmp: Path) -> Path:
    shutil.copytree(ROOT / "docs", tmp / "docs", ignore=shutil.ignore_patterns("*.md"))
    return tmp


class TestBuild(unittest.TestCase):
    def setUp(self):
        self.d = u4.build(ROOT)

    def test_five_question_views_plus_gfw_panel(self):
        self.assertEqual([v["id"] for v in self.d["views"]], ["q1", "q2", "q3", "q4", "q5"])
        self.assertIn("not a full year", self.d["scope"])
        self.assertIn("Global Fishing Watch", self.d["gfw"]["credit"])
        self.assertIn("not measured", self.d["gfw"]["blocker"])

    def test_every_number_equals_its_receipt_and_names_its_sha(self):
        n = 0
        for m in [m for v in self.d["views"] for m in v["metrics"] + v["uncertainty"]] + self.d["gfw"]["metrics"]:
            raw = (ROOT / m["receipt"]).read_bytes()
            self.assertEqual(m["receipt_sha256"], hashlib.sha256(raw).hexdigest())
            doc = json.loads(raw)
            if m.get("kind") == "ratio":
                num = sum(_get(doc, p) for p in m["numerator"])
                den = sum(_get(doc, p) for p in m["denominator"])
                self.assertEqual(m["value"], round(num / den, 4))
            else:
                self.assertEqual(m["value"], _get(doc, m["path"]))
            n += 1
        self.assertGreater(n, 50)

    def test_fractions_are_marked_and_range_checked(self):
        q1 = self.d["views"][0]
        frac = [m for m in q1["uncertainty"] if m.get("kind") == "fraction"]
        self.assertEqual([m["path"] for m in frac], ["in_study.unknown_fraction"])
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp)
        _docs_copy(tmp)
        p = tmp / "docs/q1_month_run.json"
        doc = json.loads(p.read_text())
        doc["in_study"]["unknown_fraction"] = 23.34
        p.write_text(json.dumps(doc))
        with self.assertRaisesRegex(ValueError, "fraction"):
            u4.build(tmp)

    def test_q1_series_is_the_receipts_per_day_table(self):
        q1 = self.d["views"][0]
        per_day = json.loads((ROOT / "docs/q1_month_run.json").read_text())["in_study"]["per_day"]
        self.assertEqual(len(q1["series"]["rows"]), len(per_day))
        for day, sup, drop, unk in q1["series"]["rows"]:
            self.assertEqual([sup, drop, unk], [per_day[day][k] for k in ("supported", "coverage_drop", "unknown")])

    def test_no_identifier_like_strings_and_no_refs(self):
        text = json.dumps(self.d)
        strings = re.findall(r'"([^"]*)"', text)
        self.assertFalse([s for s in strings if u4.NINE_DIGITS.search(s)])
        self.assertNotIn("gs07-artifact:", text)
        self.assertNotIn("hdfs://", text)

    def test_limits_avoid_intent_claims(self):
        for v in self.d["views"]:
            low = v["limits"].lower()
            self.assertTrue("not proof" in low or "not " in low, v["id"])
            for w in ("smuggl", "illegal", "guilty", "crime", "dark fleet"):
                self.assertNotIn(w, low)


class TestBuildRefuses(unittest.TestCase):
    def _edit(self, name, fn):
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp)
        _docs_copy(tmp)
        p = tmp / "docs" / name
        doc = json.loads(p.read_text())
        fn(doc)
        p.write_text(json.dumps(doc))
        return tmp

    def test_a_missing_receipt_path_is_refused(self):
        root = self._edit("gs08_silver_day_yarn_run.json", lambda d: d["counts"].pop("mmsis"))
        with self.assertRaisesRegex(ValueError, "counts.mmsis"):
            u4.build(root)

    def test_an_identifier_like_string_is_refused(self):
        root = self._edit("gs09_file_replay_seam_run.json", lambda d: d.update(status="ref 123456789"))
        with self.assertRaisesRegex(ValueError, "nine-digit"):
            u4.build(root)

    def test_a_zero_denominator_is_refused(self):
        root = self._edit("gs09_file_replay_seam_run.json", lambda d: d["finalization"].update(finalized=0))
        with self.assertRaisesRegex(ValueError, "denominator"):
            u4.build(root)

    def test_a_changed_receipt_changes_the_page_data(self):
        root = self._edit("gs08_silver_day_yarn_run.json", lambda d: d["counts"].update(mmsis=1))
        q3 = u4.build(root)["views"][2]
        self.assertEqual(next(m for m in q3["metrics"] if m.get("path") == "counts.mmsis")["value"], 1)


class TestCalibrationPanel(unittest.TestCase):
    def test_pending_until_a_summary_is_committed(self):
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp)
        _docs_copy(tmp)
        (tmp / "docs" / "u2_calibration_gs07_summary.json").unlink(missing_ok=True)
        self.assertEqual(u4.build(tmp)["views"][4]["calibration"]["status"], "pending")

    def test_a_summary_with_refs_is_refused(self):
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp)
        _docs_copy(tmp)
        (tmp / "docs" / "u2_calibration_gs07_summary.json").write_text(json.dumps(
            {"kind": "gs17_u2_calibration_summary", "units": ["gs07-artifact:abc"]}))
        with self.assertRaisesRegex(ValueError, "identifier-free"):
            u4.build(tmp)


def _merged(unresolved=True):
    units = [{"unit": "gs07-artifact:" + "a" * 64, "stratum": "flagged:all_candidate|span_2-4h|degree_4+",
              "label": "pattern_supported", "agreed": True, "decision": "agreed", "probability": 0.5, "weight": 2.0,
              "votes": {"r1": ["pattern_supported", "side_by_side_slow"], "r2": ["pattern_supported", "side_by_side_slow"]}},
             {"unit": "gs07-artifact:" + "b" * 64, "stratum": "unflagged:n1_fragmented",
              "label": None if unresolved else "insufficient_evidence", "agreed": False,
              "decision": None if unresolved else "adjudicated", "probability": 0.25, "weight": 4.0,
              "votes": {"r1": ["pattern_supported", "x"], "r2": ["insufficient_evidence", "y"]}}]
    return {"schema": "gs17-u2-merge-v1", "mode": "calibration", "review_fingerprint": "f" * 64,
            "evidence_bundle_sha256": "e" * 64, "status": "needs_adjudication" if unresolved else "resolved",
            "unresolved": [units[1]["unit"]] if unresolved else [], "agreement_rate": 0.5, "units": units,
            "strata": {}, "weighted": None if unresolved else {"estimate": 0.5}}


class TestCalibrationSummary(unittest.TestCase):
    def test_summary_is_identifier_free_and_counts_labels_by_stratum_kind(self):
        s = u4.calibration_summary(_merged(), protocol_id="cal-x", reviewers=["r1", "r2"])
        text = json.dumps(s)
        self.assertNotIn("gs07-artifact:", text)
        self.assertNotIn('"votes"', text)
        self.assertEqual(s["kind"], "gs17_u2_calibration_summary")
        self.assertEqual(s["mode"], "calibration")
        self.assertEqual((s["units"], s["unresolved"], s["agreement_rate"]), (2, 1, 0.5))
        self.assertEqual(s["labels_by_stratum_kind"],
                         {"flagged": {"pattern_supported": 1}, "unflagged": {"unresolved": 1}})
        self.assertIsNone(s["weighted"])
        self.assertIn("adjudicat", s["weighted_note"])

    def test_resolved_merge_carries_the_weighted_estimate(self):
        s = u4.calibration_summary(_merged(False), protocol_id="cal-x", reviewers=["r1", "r2"])
        self.assertEqual((s["status"], s["unresolved"], s["weighted"]), ("resolved", 0, {"estimate": 0.5}))

    def test_refuses_anything_but_a_calibration_merge(self):
        for bad in (dict(_merged(), mode="holdout"), dict(_merged(), schema="other")):
            with self.assertRaises(ValueError):
                u4.calibration_summary(bad, protocol_id="cal-x", reviewers=["r1", "r2"])

    def test_the_committed_summary_feeds_the_q5_panel(self):
        cal = u4.build(ROOT)["views"][4]["calibration"]
        self.assertEqual(cal["status"], "merged")
        self.assertEqual(cal["summary"]["units"], 50)


class TestPage(unittest.TestCase):
    def setUp(self):
        self.html = PAGE.read_text()

    def test_page_passes_the_honesty_checks(self):
        self.assertEqual(u4.page_problems(self.html), [])

    def test_page_types_no_numbers_of_its_own(self):
        body = re.sub(r"<style>.*?</style>", "", self.html, flags=re.S)
        self.assertFalse(re.findall(r"(?<![\w#.-])\d{3,}(?![\w%])", body), "numbers must come from the data file")

    def test_checks_catch_intent_wording_and_a_missing_credit(self):
        self.assertTrue(u4.page_problems(self.html + "<p>suspicious vessel</p>"))
        self.assertTrue(u4.page_problems(self.html.replace("Global Fishing Watch", "GFW")))


class TestScript(unittest.TestCase):
    def test_writes_the_data_file_the_page_loads(self):
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp)
        out = tmp / "u4_demo.json"
        r = subprocess.run([sys.executable, str(ROOT / "scripts/build_u4_demo.py"), "--out", str(out)],
                           capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(json.loads(out.read_text()), json.loads(json.dumps(u4.build(ROOT))))
        self.assertIn("data/u4_demo.json", PAGE.read_text())


if __name__ == "__main__":
    unittest.main()
