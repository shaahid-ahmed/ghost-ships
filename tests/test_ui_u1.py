"""GS-12 U1 page and snapshot CLI: provenance, abstention, endpoint-only markers, claim discipline."""
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
PAGE = ROOT / "dashboard/u1_pilot_map.html"
sys.path.insert(0, str(ROOT / "tests"))

from test_ui_honesty import BANNED_STEMS, BANNED_WORDS  # noqa: E402
from test_ui_snapshot import standard_events, verified_world, write_run  # noqa: E402


def check_u1_page(html):
    for needed in ("provenance-banner", "NO SNAPSHOT LOADED", "PILOT_SAMPLE", "UNVERIFIED_RUN",
                   "Candidate for human review only — not a finding about any vessel.",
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
        hermetic = []
        if "--source-manifest" not in args:  # never let the developer's real data/raw leak in
            hermetic = ["--source-manifest", "/nonexistent/_manifest.jsonl", "--raw-dir", "/nonexistent"]
        return subprocess.run([sys.executable, str(self.SCRIPT), *args, *hermetic],
                              capture_output=True, text=True, cwd=ROOT)

    def test_builds_snapshot_from_run(self):
        with tempfile.TemporaryDirectory() as d:
            run = write_run(d, standard_events())
            out = Path(d) / "snap.json"
            r = self.run_cli("--run", str(run), "--out", str(out), "--no-coastline")
            self.assertEqual(r.returncode, 0, r.stderr)
            doc = json.loads(out.read_text())
            self.assertEqual(doc["data_provenance"], "UNVERIFIED_RUN")  # no verified sources here
            self.assertEqual(doc["manifest"]["cap"], 500)  # configs/config.yaml ui_max_events
            self.assertIn("markers", r.stdout)
            self.assertIn("UNVERIFIED", r.stdout)

    def test_caller_supplied_chain_is_not_real_data_through_cli(self):
        # PR #33 re-review reproduction: synthetic bytes + a local complete manifest + matching
        # hashes + an overridden --expected-summary must not be labelled real NOAA AIS.
        with tempfile.TemporaryDirectory() as d:
            w = verified_world(d)
            out = Path(d) / "snap.json"
            r = self.run_cli("--run", str(w["run"]), "--out", str(out), "--no-coastline",
                             "--source-manifest", str(w["source_manifest"]), "--raw-dir", str(w["raw_dir"]),
                             "--expected-summary", str(w["expected_summary"]))
            self.assertEqual(r.returncode, 0, r.stderr)
            doc = json.loads(out.read_text())
            self.assertEqual(doc["data_provenance"], "UNVERIFIED_RUN")
            self.assertTrue(doc["manifest"]["provenance"]["checks"]["trusted_summary"].startswith("fail"))
            self.assertIn("trusted_summary", r.stdout)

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

    def test_dev_server_binds_loopback_only(self):
        # PR #33 review: the identifier-bearing snapshot must not be served on every interface.
        make = (ROOT / "Makefile").read_text()
        ui = make[make.index("\nui:"):].split("\n\n")[0]
        self.assertIn("http.server", ui)
        self.assertRegex(ui, r"--bind 127\.0\.0\.1\b")
        # A relative .venv/bin/python breaks after `cd dashboard`; serve the folder without changing into it.
        self.assertNotIn("cd dashboard", ui)
        self.assertIn("--directory dashboard", ui)

    def test_default_output_is_git_ignored(self):
        r = subprocess.run(["git", "check-ignore", "-q", "dashboard/data/u1_snapshot.json"], cwd=ROOT)
        self.assertEqual(r.returncode, 0, "the snapshot holds MMSIs and must be git-ignored")


if __name__ == "__main__":
    unittest.main()


# --------------------------------------------------------------------------- browser

def find_chrome():
    import os
    import shutil
    for c in (os.environ.get("CHROME"), "google-chrome", "google-chrome-stable", "chromium",
              "chromium-browser", "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"):
        if c and (shutil.which(c) or Path(c).is_file()):
            return shutil.which(c) or c
    return None


# Appended to a temporary copy of the page only; the shipped page carries no test code.
SELFTEST = r"""
<script>
(function(){
  function run(){
    if (!doc) return setTimeout(run, 20);
    const out = {}, rows = () => [...document.querySelectorAll('#rows tr')];
    const g = document.querySelector('g.marker');
    g.dispatchEvent(new MouseEvent('click', {bubbles:true}));
    const key = [...markers].find(([k, m]) => m === g)[0];
    out.click_row = rows().filter(r => r.getAttribute('aria-selected') === 'true').map(r => r.dataset.key);
    out.click_other = [...new Set(rows().filter(r => r.dataset.key !== key).map(r => r.getAttribute('aria-selected')))];
    out.click_marker = g.getAttribute('aria-pressed');
    out.click_key = key;
    const sel = rows().find(r => r.dataset.key === key);
    out.click_outline = getComputedStyle(sel).outlineStyle;
    const target = rows().find(r => r.dataset.key !== key && markers.has(r.dataset.key));
    target.dispatchEvent(new KeyboardEvent('keydown', {key:'Enter', bubbles:true}));
    out.key_row = rows().filter(r => r.getAttribute('aria-selected') === 'true').map(r => r.dataset.key);
    out.key_target = target.dataset.key;
    out.key_marker = markers.get(target.dataset.key).getAttribute('aria-pressed');
    out.key_old_marker = g.getAttribute('aria-pressed');
    const m2 = markers.get(key);
    m2.dispatchEvent(new KeyboardEvent('keydown', {key:' ', bubbles:true}));
    out.space_row = rows().filter(r => r.getAttribute('aria-selected') === 'true').map(r => r.dataset.key);
    out.detail_has_disclaimer = document.getElementById('detail').textContent.includes('not a finding about any vessel');
    out.banner_red = document.getElementById('provenance-banner').classList.contains('error');
    out.banner_text = document.getElementById('provenance-banner').textContent;
    const injected = all.find(e => JSON.stringify(e.geometry || '').includes('MARKUP'));
    if (injected) {
      rows().find(r => r.dataset.key === keyOf(injected)).dispatchEvent(new MouseEvent('click', {bubbles:true}));
      out.inject_nodes = document.querySelectorAll('#detail b, #markers-check b').length;
      out.inject_text = document.getElementById('detail').textContent.includes('<b>BENIGN-MARKUP</b>');
    }
    const pre = document.createElement('pre'); pre.id = 'selftest'; pre.textContent = JSON.stringify(out);
    document.body.appendChild(pre);
  }
  run();
})();
</script>
"""


@unittest.skipUnless(find_chrome(), "no headless Chrome/Chromium available")
class TestBrowserLinking(unittest.TestCase):
    """PR #33 review: row<->marker selection in a real browser, including keyboard activation."""

    def render(self, verified, tamper=None):
        import functools
        import http.server
        import threading
        from ghost_ships.ui import snapshot as snap
        with tempfile.TemporaryDirectory() as d:
            site = Path(d) / "site"
            (site / "data").mkdir(parents=True)
            page = PAGE.read_text().replace("</body>", SELFTEST + "</body>")
            (site / "u1_pilot_map.html").write_text(page)
            if verified:
                w = verified_world(Path(d) / "world")
                with mock.patch.object(snap, "TRUSTED_SUMMARY", w["expected_summary"]), \
                        mock.patch.object(snap, "PILOT_ANCHOR", w["anchor"]):
                    doc = snap.build_snapshot(w["run"], max_events=500, source_manifest=w["source_manifest"],
                                              raw_dir=w["raw_dir"], expected_summary=w["expected_summary"])
            else:
                doc = snap.build_snapshot(write_run(Path(d) / "runs", standard_events()), max_events=500)
            if tamper:
                tamper(doc)  # a hand-edited snapshot file, past the builder's checks
            snap.write_snapshot(doc, site / "data/u1_snapshot.json")
            handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(site))
            handler.log_message = lambda *a: None
            srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
            threading.Thread(target=srv.serve_forever, daemon=True).start()
            self.addCleanup(srv.server_close)
            self.addCleanup(srv.shutdown)
            url = f"http://127.0.0.1:{srv.server_address[1]}/u1_pilot_map.html"
            r = subprocess.run([find_chrome(), "--headless=new", "--disable-gpu", "--no-sandbox",
                                f"--user-data-dir={d}/profile", "--virtual-time-budget=5000",
                                "--dump-dom", url], capture_output=True, text=True, timeout=90)
            m = re.search(r'<pre id="selftest">(.*?)</pre>', r.stdout, re.S)
            self.assertIsNotNone(m, r.stderr[-2000:])
            return json.loads(m.group(1).replace("&quot;", '"').replace("&amp;", "&"))

    def test_unverified_snapshot_keeps_red_banner(self):
        out = self.render(verified=False)
        self.assertTrue(out["banner_red"])
        self.assertTrue(out["banner_text"].startswith("UNVERIFIED RUN"), out["banner_text"])

    def test_verified_snapshot_banner(self):
        out = self.render(verified=True)
        self.assertFalse(out["banner_red"])
        self.assertTrue(out["banner_text"].startswith("PILOT SAMPLE"), out["banner_text"])

    def test_row_and_marker_selection_round_trip(self):
        out = self.render(verified=False)
        self.assertEqual(out["click_row"], [out["click_key"]])
        self.assertEqual(out["click_other"], ["false"])
        self.assertEqual(out["click_marker"], "true")
        self.assertEqual(out["click_outline"], "solid")  # matches tr[aria-selected="true"] styling
        self.assertEqual(out["key_row"], [out["key_target"]])
        self.assertEqual((out["key_marker"], out["key_old_marker"]), ("true", "false"))
        self.assertEqual(out["space_row"], [out["click_key"]])
        self.assertTrue(out["detail_has_disclaimer"])

    def test_snapshot_values_render_as_text_not_markup(self):
        # PR #33 re-review: the builder rejects this, but the page is the output-escaping boundary.
        def tamper(doc):
            e = next(e for e in doc["events"] if e["status"] == "censored")
            e["geometry"] = {"type": "MultiPoint", "coordinates": [["<b>BENIGN-MARKUP</b>", "<b>BENIGN-MARKUP</b>"]]}
            doc["manifest"]["markers"] = "<b>BENIGN-MARKUP</b>"
        out = self.render(verified=False, tamper=tamper)
        self.assertEqual(out["inject_nodes"], 0)
        self.assertTrue(out["inject_text"])
