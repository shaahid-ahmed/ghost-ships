"""GS-12 U1 page and snapshot CLI: provenance, abstention, endpoint-only markers, claim discipline."""
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
PAGE = ROOT / "dashboard/u1_pilot_map.html"
sys.path.insert(0, str(ROOT / "tests"))

from test_ui_honesty import BANNED_STEMS, BANNED_WORDS  # noqa: E402
from test_ui_snapshot import standard_events, write_run  # noqa: E402


def check_u1_page(html):
    for needed in ("provenance-banner", "NO SNAPSHOT LOADED", "PILOT_SAMPLE",
                   "data/u1_snapshot.json", "unknown (not scored)", "open / right-censored",
                   "Limits:", "markers drawn", "manifest", "Global Fishing Watch",
                   "no mappable position", "t-from", "t-to"):
        if needed not in html:
            raise ValueError(f"page missing required element: {needed}")
    low = html.lower()
    for word in BANNED_WORDS:
        if re.search(rf"\b{word}\b", low):
            raise ValueError(f"page uses accusatory language: {word}")
    for stem in BANNED_STEMS:
        if stem in low:
            raise ValueError(f"page uses accusatory language: {stem}")
    m = re.search(r"function drawMarkers\(\)\{(.*?)\nfunction ", html, re.S)
    if not m:
        raise ValueError("page missing drawMarkers")
    for shape in ("'line'", "'polyline'", "'path'", "'polygon'"):
        if shape in m.group(1):
            raise ValueError(f"event markers must be endpoints only, found {shape}")
    return True


class TestU1Page(unittest.TestCase):
    def setUp(self):
        self.html = PAGE.read_text()

    def test_page_meets_honesty_requirements(self):
        self.assertTrue(check_u1_page(self.html))

    def test_rejects_interpolated_route(self):
        bad = self.html.replace("const pts = e.geometry.coordinates.map(proj);",
                                "const pts = e.geometry.coordinates.map(proj); el('polyline', {}, g);")
        self.assertNotEqual(bad, self.html)
        with self.assertRaisesRegex(ValueError, "endpoints only"):
            check_u1_page(bad)

    def test_rejects_accusatory_copy(self):
        with self.assertRaisesRegex(ValueError, "accusatory"):
            check_u1_page(self.html + "<p>vessel went dark illegally</p>")

    def test_rejects_missing_load_failure_banner(self):
        with self.assertRaisesRegex(ValueError, "required element"):
            check_u1_page(self.html.replace("NO SNAPSHOT LOADED", "Pilot data"))

    def test_page_does_not_claim_synthetic_or_full_year(self):
        self.assertNotIn("SYNTHETIC FIXTURE", self.html)
        self.assertNotIn("FULL 2024", self.html)


class TestBuildCli(unittest.TestCase):
    SCRIPT = ROOT / "scripts/build_ui_snapshot.py"

    def run_cli(self, *args):
        return subprocess.run([sys.executable, str(self.SCRIPT), *args],
                              capture_output=True, text=True, cwd=ROOT)

    def test_builds_snapshot_from_run(self):
        with tempfile.TemporaryDirectory() as d:
            run = write_run(d, standard_events())
            out = Path(d) / "snap.json"
            r = self.run_cli("--run", str(run), "--out", str(out), "--no-coastline")
            self.assertEqual(r.returncode, 0, r.stderr)
            doc = json.loads(out.read_text())
            self.assertEqual(doc["data_provenance"], "PILOT_SAMPLE")
            self.assertEqual(doc["manifest"]["cap"], 500)  # configs/config.yaml ui_max_events
            self.assertIn("markers", r.stdout)

    def test_fails_nonzero_without_a_run(self):
        with tempfile.TemporaryDirectory() as d:
            r = self.run_cli("--runs-root", d, "--out", str(Path(d) / "s.json"), "--no-coastline")
            self.assertNotEqual(r.returncode, 0)
            self.assertIn("no pilot run", r.stderr)
            self.assertFalse((Path(d) / "s.json").exists())

    def test_fails_nonzero_on_unreconciled_run(self):
        with tempfile.TemporaryDirectory() as d:
            run = write_run(d, standard_events(),
                            mutate_summary=lambda s: s.update(events_total=s["events_total"] + 1))
            out = Path(d) / "s.json"
            r = self.run_cli("--run", str(run), "--out", str(out), "--no-coastline")
            self.assertNotEqual(r.returncode, 0)
            self.assertFalse(out.exists())

    def test_default_output_is_git_ignored(self):
        r = subprocess.run(["git", "check-ignore", "-q", "dashboard/data/u1_snapshot.json"], cwd=ROOT)
        self.assertEqual(r.returncode, 0, "the snapshot holds MMSIs and must be git-ignored")


if __name__ == "__main__":
    unittest.main()
