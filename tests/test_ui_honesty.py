"""Guards for the UI ladder: provenance, abstention and claim discipline."""
import json
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "dashboard/fixtures/example_events.synthetic.json"
PAGE = ROOT / "dashboard/u0_review.html"
# Whole-word checks: "provenance" legitimately contains "proven".
BANNED_WORDS = ("illegal", "illegally", "guilty", "criminal", "conviction",
                "proven", "proof", "caught", "perpetrator")
BANNED_STEMS = ("smuggl",)
REQUIRED_KEYS = {"event_id", "alert_id", "detector", "participants", "window_start",
                 "window_end", "status", "coverage_status", "evidence", "evidence_refs",
                 "triage_score", "limitations", "geometry", "synthetic"}


def check_fixture(doc):
    if doc.get("data_provenance") != "SYNTHETIC_FIXTURE":
        raise ValueError("fixture must declare SYNTHETIC_FIXTURE provenance")
    if not doc.get("events"):
        raise ValueError("fixture has no events")
    for e in doc["events"]:
        missing = REQUIRED_KEYS - set(e)
        if missing:
            raise ValueError(f"event missing keys: {sorted(missing)}")
        if e.get("synthetic") is not True:
            raise ValueError("every fixture event must be flagged synthetic")
        if not str(e.get("limitations", "")).strip():
            raise ValueError("every event needs a limitations statement")
        if e["status"] == "provisional" and e["event_id"] is not None:
            raise ValueError("provisional records carry alert_id, not event_id")
        if e["geometry"] is None and "no single location" not in e["limitations"].lower():
            raise ValueError("a geometry-less event must explain why in its limits")
    if not any(e["coverage_status"] == "unknown" for e in doc["events"]):
        raise ValueError("fixture must include an abstaining (unknown) example")
    return len(doc["events"])


def check_page(html):
    for needed in ("SYNTHETIC FIXTURE", "provenance-banner", "unknown (not scored)",
                   "open / right-censored", "Limits:"):
        if needed not in html:
            raise ValueError(f"page missing required element: {needed}")
    low = html.lower()
    for word in BANNED_WORDS:
        if re.search(rf"\b{word}\b", low):
            raise ValueError(f"page uses accusatory language: {word}")
    for stem in BANNED_STEMS:
        if stem in low:
            raise ValueError(f"page uses accusatory language: {stem}")
    return True


class TestUiHonesty(unittest.TestCase):
    def setUp(self):
        self.doc = json.loads(FIXTURE.read_text())
        self.html = PAGE.read_text()

    def test_fixture_is_labelled_and_complete(self):
        self.assertGreaterEqual(check_fixture(self.doc), 3)

    def test_page_shows_provenance_and_abstention(self):
        self.assertTrue(check_page(self.html))

    def test_checker_rejects_unlabelled_fixture(self):
        bad = dict(self.doc, data_provenance="MEASURED")
        with self.assertRaisesRegex(ValueError, "SYNTHETIC_FIXTURE"):
            check_fixture(bad)

    def test_checker_rejects_event_without_limits(self):
        bad = json.loads(FIXTURE.read_text())
        bad["events"][0]["limitations"] = "  "
        with self.assertRaisesRegex(ValueError, "limitations"):
            check_fixture(bad)

    def test_checker_rejects_missing_unknown_example(self):
        bad = json.loads(FIXTURE.read_text())
        for e in bad["events"]:
            if e["coverage_status"] == "unknown":
                e["coverage_status"] = "supported"
        with self.assertRaisesRegex(ValueError, "unknown"):
            check_fixture(bad)

    def test_checker_rejects_accusatory_copy(self):
        with self.assertRaisesRegex(ValueError, "accusatory"):
            check_page(self.html + "<p>This vessel was caught smuggling.</p>")

    def test_checker_rejects_missing_banner(self):
        with self.assertRaisesRegex(ValueError, "required element"):
            check_page(self.html.replace("SYNTHETIC FIXTURE", "Live data"))

    def test_ui_ladder_documents_every_iteration(self):
        plan = (ROOT / "docs/ui_plan.md").read_text()
        for stage in ("U0", "U1", "U2", "U3", "U4"):
            self.assertIn(f"**{stage}**", plan)
