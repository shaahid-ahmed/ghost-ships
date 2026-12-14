"""GS-17 (U2 slice): GS-07 close-pair display records, snapshot and page. Pure Python, no Spark.

Synthetic fixes only. The Spark extract script that produces the private display file from a
persisted silver day is tested in tests/test_close_pairs_silver.py.
"""
import copy
import hashlib
import json
from pathlib import Path
import re
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))

from ghost_ships.detectors import close_pairs_day as cpd  # noqa: E402
from ghost_ships.ui import close_pair_display as disp  # noqa: E402
from ghost_ships.ui import close_pair_snapshot as snap  # noqa: E402
from test_close_pairs_day import DAY0, P, side_by_side, track  # noqa: E402
from test_ui_honesty import BANNED_STEMS, BANNED_WORDS  # noqa: E402

PAGE = ROOT / "dashboard/u2_close_pairs.html"
SNAP = "9" * 64


def synthetic_day():
    """A candidate (3 h), a short pair, an unknown-speed pair and one still open at day end."""
    fixes = (side_by_side(DAY0, DAY0 + 3 * 3600, sep_m=150) +
             side_by_side(DAY0 + 5 * 3600, DAY0 + 5 * 3600 + 1200, lat=40.6, sep_m=300,
                          a="367000003", b="367000004") +
             track("367000005", 40.7, -73.9, DAY0 + 7200, DAY0 + 4 * 3600, 60, "e-", sog=None) +
             track("367000006", 40.7 + 200 / 111195.0, -73.9, DAY0 + 7200, DAY0 + 4 * 3600, 60, "f-") +
             side_by_side(DAY0 + 86400 - 1800, DAY0 + 86400 - 60, lat=40.4, sep_m=100,
                          a="367000007", b="367000008"))
    fixes = [f._replace(source_snapshot=SNAP) for f in fixes]
    run = cpd.run_day(fixes, P, DAY0, window_s=3600)
    return run, fixes


def events_text(run):
    """Byte-for-byte what scripts/gs07_silver_day.py writes as events.jsonl."""
    return "".join(json.dumps(cpd.segment_record(s), sort_keys=True) + "\n"
                   for s in sorted(run["segments"], key=lambda s: (s.start, s.mmsi_a, s.mmsi_b)))


class TestDisplayRecords(unittest.TestCase):
    def setUp(self):
        self.run, self.fixes = synthetic_day()
        self.recs = disp.display_records(self.run["segments"], self.fixes)

    def test_one_record_per_segment_in_events_order_bound_to_its_events_line(self):
        lines = events_text(self.run).splitlines()
        self.assertEqual(len(self.recs), len(lines))
        statuses = {r["status"] for r in self.recs}
        self.assertTrue({"candidate", "below_min_span", "unknown", "open"} <= statuses, statuses)
        for rec, line in zip(self.recs, lines):
            event = json.loads(line)
            self.assertEqual(rec["segment_key"], hashlib.sha256(line.encode()).hexdigest()[:32])
            for k, v in event.items():
                if k != "contact_rows":
                    self.assertEqual(rec[k], v, k)
            self.assertNotIn("contact_rows", rec)

    def test_events_text_helper_equals_the_driver_serialization(self):
        self.assertEqual(disp.events_text(self.run["segments"]), events_text(self.run))

    def test_separation_has_one_point_per_contact_and_its_minimum_is_the_segment_minimum(self):
        for rec, seg in zip(self.recs, sorted(self.run["segments"],
                                              key=lambda s: (s.start, s.mmsi_a, s.mmsi_b))):
            sep = rec["separation"]
            self.assertEqual(len(sep), seg.n_contacts)
            self.assertEqual([p[0] for p in sep], sorted(p[0] for p in sep))
            self.assertTrue(all(p[0] >= 0 for p in sep))
            self.assertEqual(min(p[1] for p in sep), rec["min_dist_m"])
            self.assertEqual(rec["closest"]["dist_m"], rec["min_dist_m"])

    def test_closest_approach_holds_two_observed_fixes_one_per_participant(self):
        where = {(f.mmsi, f.t): f for f in self.fixes}
        for rec in self.recs:
            c = rec["closest"]
            self.assertEqual([c["a"]["mmsi"], c["b"]["mmsi"]], rec["participants"])
            for side in ("a", "b"):
                f = where[(c[side]["mmsi"], cpd_epoch(c[side]["t"]))]
                self.assertEqual((c[side]["lat"], c[side]["lon"]), (f.lat, f.lon))

    def test_closest_fixes_follow_participant_order_even_when_row_keys_sort_the_other_way(self):
        fixes = (track("367000001", 40.5, -74.0, DAY0, DAY0 + 3 * 3600, 60, "z-") +
                 track("367000002", 40.5 + 150 / 111195.0, -74.0, DAY0, DAY0 + 3 * 3600, 60, "a-"))
        run = cpd.run_day(fixes, P, DAY0, window_s=3600)
        (seg,) = run["segments"]
        flipped = _replace(seg, contact_rows=tuple((b, a) for a, b in seg.contact_rows))
        (rec,) = disp.display_records([flipped], fixes)  # rows listed B-first: order must hold
        self.assertEqual(rec["participants"], ["367000001", "367000002"])
        self.assertEqual(rec["closest"]["a"]["lat"], 40.5)
        self.assertEqual([rec["closest"]["a"]["mmsi"], rec["closest"]["b"]["mmsi"]], rec["participants"])

    def test_missing_fix_or_count_drift_fails_closed(self):
        segs = self.run["segments"]
        with self.assertRaisesRegex(ValueError, "not among the fixes"):
            disp.display_records(segs, self.fixes[1:])
        seg = next(s for s in segs if s.n_contacts > 1)
        bad = [s if s is not seg else _replace(seg, n_contacts=seg.n_contacts + 1) for s in segs]
        with self.assertRaisesRegex(ValueError, "contacts"):
            disp.display_records(bad, self.fixes)
        bad = [s if s is not seg else _replace(seg, min_dist_m=seg.min_dist_m + 5) for s in segs]
        with self.assertRaisesRegex(ValueError, "closest"):
            disp.display_records(bad, self.fixes)

    def test_display_receipt_is_identifier_free_and_binds_both_files(self):
        text = disp.display_text(self.recs)
        r = disp.display_receipt(self.recs, text, events_text=events_text(self.run))
        blob = json.dumps(r)
        for f in self.fixes:
            self.assertNotIn(str(f.mmsi), blob)
            self.assertNotIn(str(f.row_id), blob)
        self.assertEqual(r["display"]["sha256"], hashlib.sha256(text.encode()).hexdigest())
        self.assertEqual(r["display"]["count"], len(self.recs))
        self.assertTrue(r["display"]["contains_vessel_identifiers"])
        self.assertEqual(r["events"]["sha256"],
                         hashlib.sha256(events_text(self.run).encode()).hexdigest())
        self.assertEqual(r["display"]["separation_points"], sum(s.n_contacts for s in self.run["segments"]))
        self.assertEqual(r["segments_by_status"],
                         {k: sum(x["status"] == k for x in self.recs) for k in cpd.STATUSES})


def cpd_epoch(ts):
    from datetime import datetime, timezone
    return datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp()


def _replace(seg, **kw):
    from dataclasses import replace
    return replace(seg, **kw)


# ---- snapshot ---------------------------------------------------------------------------------

def gs07_receipt(run, fixes, text):
    """A GS-07 receipt shaped like docs/gs07_silver_day_parity_yarn_run.json (fields we check)."""
    summary = cpd.summarize(run, fixes, cpd.core_box(snap_region()))
    held = sum(s.n_contacts for s in run["segments"])
    return {"status": "gs07_silver_day_ok_pair_with_yarn_status", "code_sha": "f52bdd9",
            "config_hash": "466568343ac0add1", "source_date": "2024-01-02",
            "region": {"name": "ny_bight", "core": cpd.core_box(snap_region()),
                       "selection_box": cpd.selection_box(snap_region(), P)},
            "selection": {"source_snapshot": SNAP, "selected": len(fixes)},
            "thresholds": {"encounter_max_meters": 500, "encounter_time_tolerance_seconds": 60,
                           "encounter_min_hours": 2.0, "encounter_max_knots": 1.0},
            "summary": summary, "day_parity": {"equal": True, "segment_contacts": held},
            "events": {"count": len(run["segments"]),
                       "sha256": hashlib.sha256(text.encode()).hexdigest(),
                       "contains_vessel_identifiers": True}}


def snap_region():
    from ghost_ships.detectors import q1_pilot as q1
    return q1.Region("ny_bight", **q1.REGIONS["ny_bight"], margin_km=0)


class World:
    """A private display file, its display receipt and the GS-07 receipt, all consistent."""

    def __init__(self, tmp):
        self.tmp = Path(tmp)
        run, fixes = synthetic_day()
        ev = events_text(run)
        self.recs = disp.display_records(run["segments"], fixes)
        text = disp.display_text(self.recs)
        self.display = self.tmp / "display.jsonl"
        self.display.write_text(text)
        self.receipt = gs07_receipt(run, fixes, ev)
        self.dreceipt = disp.display_receipt(self.recs, text, events_text=ev)
        self.dreceipt.update({"source_date": "2024-01-02", "source_snapshot": SNAP,
                              "config_hash": "466568343ac0add1", "code_sha": "f52bdd9",
                              "region": self.receipt["region"]})
        self.save()

    def save(self):
        self.receipt_path = self.tmp / "gs07_receipt.json"
        self.dreceipt_path = self.tmp / "display_receipt.json"
        self.receipt_path.write_text(json.dumps(self.receipt, indent=2, sort_keys=True) + "\n")
        self.dreceipt_path.write_text(json.dumps(self.dreceipt, indent=2, sort_keys=True) + "\n")

    def anchor(self):
        return {"gs07_receipt": self.receipt_path, "display_receipt": self.dreceipt_path,
                "gs07_receipt_sha256": sha(self.receipt_path),
                "display_receipt_sha256": sha(self.dreceipt_path)}

    def build(self, anchor=None, **kw):
        return snap.build_snapshot(self.display, gs07_receipt=self.receipt_path,
                                   display_receipt=self.dreceipt_path,
                                   anchor=self.anchor() if anchor is None else anchor,
                                   page_size=kw.pop("page_size", 500), **kw)


def sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


class TestSnapshot(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.w = World(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_verified_snapshot_states_scope_and_proximity_only(self):
        doc = self.w.build()
        self.assertEqual(doc["data_provenance"], "PILOT_SAMPLE")
        b = doc["banner"]
        for needed in ("PILOT SAMPLE (1 day 2024-01-02, region ny_bight)", "Proximity only",
                       "candidates for review", "not findings or confirmed encounters",
                       "Port context unknown"):
            self.assertIn(needed, b)
        self.assertEqual(len(doc["segments"]), len(self.w.recs))
        m = doc["manifest"]
        self.assertEqual(m["segments_by_status"], self.w.receipt["summary"]["segments_by_status"])
        self.assertEqual(m["segments_in_snapshot"], self.w.receipt["events"]["count"])
        self.assertEqual(m["events_sha256"], self.w.receipt["events"]["sha256"])
        self.assertEqual(m["display_sha256"], sha(self.w.display))
        self.assertEqual(m["default_status"], "candidate")
        self.assertEqual(m["page_size"], 500)
        self.assertTrue(m["provenance"]["verified"])

    def test_every_status_is_loaded_and_counted_none_hidden(self):
        doc = self.w.build(page_size=1)
        got = {k: sum(s["status"] == k for s in doc["segments"]) for k in cpd.STATUSES}
        self.assertEqual(got, self.w.receipt["summary"]["segments_by_status"])
        self.assertEqual(doc["manifest"]["page_size"], 1)

    def test_without_a_gap_run_the_gap_layer_is_absent_and_says_why(self):
        doc = self.w.build()
        self.assertEqual({s["detector"] for s in doc["segments"]}, {"close_pair"})
        layers = doc["layers"]
        self.assertEqual(layers["close_pair"]["status"], "loaded")
        self.assertTrue(layers["close_pair"]["banner"].startswith("Close pairs: 2024-01-02"))
        self.assertEqual(layers["gap"]["status"], "not_loaded")
        self.assertIn("#18", layers["gap"]["note"])
        self.assertEqual(layers["gap"]["events"], [])

    def gap_doc(self, verified=False):
        from unittest import mock
        from ghost_ships.ui import snapshot as u1
        from test_ui_snapshot import standard_events, trust_world, verified_world, write_run
        if not verified:
            return u1.build_snapshot(write_run(self.w.tmp / "runs", standard_events()), max_events=500)
        world = verified_world(self.w.tmp / "world")
        patches = trust_world(world)
        for p in patches:
            p.start()
        try:
            return u1.build_snapshot(world["run"], max_events=500, source_manifest=world["source_manifest"],
                                     raw_dir=world["raw_dir"], expected_summary=world["expected_summary"])
        finally:
            for p in patches:
                p.stop()

    def test_gap_layer_is_the_u1_pilot_day_under_its_own_banner_with_every_disposition(self):
        for verified in (False, True):
            with self.subTest(verified=verified):
                gap = self.gap_doc(verified)
                doc = self.w.build(gap=gap)
                layer = doc["layers"]["gap"]
                self.assertEqual(layer["status"], "loaded")
                self.assertEqual(layer["date"], "2024-02-05")
                self.assertTrue(layer["banner"].startswith(
                    "Q1 gaps: 2024-02-05 (pilot day; close pairs: 2024-01-02)"), layer["banner"])
                self.assertIn(gap["banner"], layer["banner"])
                self.assertEqual(layer["data_provenance"], gap["data_provenance"])
                self.assertEqual(layer["verified"], verified)
                self.assertEqual(layer["events"], gap["events"])  # all loaded dispositions, unknowns too
                self.assertIn("unknown", {e["coverage_status"] for e in layer["events"]})
                self.assertIn("censored", {e["status"] for e in layer["events"]})
                self.assertEqual(layer["manifest"], gap["manifest"])
                self.assertTrue(doc["layers"]["close_pair"]["banner"].startswith(
                    "Close pairs: 2024-01-02 (gaps: 2024-02-05 pilot day)"))
                v, gv, cv = doc["view"], gap["view"], self.w.receipt["region"]["selection_box"]
                self.assertEqual(v, {"south": min(gv["south"], cv["south"]), "west": min(gv["west"], cv["west"]),
                                     "north": max(gv["north"], cv["north"]), "east": max(gv["east"], cv["east"])})

    def test_gap_layer_must_be_gap_detector_output_from_another_day(self):
        gap = self.gap_doc()
        cases = {
            "detector": lambda g: g["events"][0].__setitem__("detector", "close_pair"),
            "disposition": lambda g: g["events"][0].__setitem__("disposition", "other_day"),
            "count": lambda g: g["manifest"].__setitem__("events_in_snapshot", 1),
            "provenance": lambda g: g.__setitem__("data_provenance", "MEASURED"),
        }
        for name, fn in cases.items():
            with self.subTest(name):
                g = copy.deepcopy(gap)
                fn(g)
                with self.assertRaises(ValueError):
                    self.w.build(gap=g)

    def test_anchor_mismatch_is_labelled_unverified_not_refused(self):
        a = self.w.anchor()
        a["display_receipt_sha256"] = "0" * 64
        doc = self.w.build(anchor=a)
        self.assertEqual(doc["data_provenance"], "UNVERIFIED_RUN")
        self.assertIn("UNVERIFIED", doc["banner"])
        self.assertNotIn("PILOT SAMPLE", doc["banner"])
        self.assertFalse(doc["manifest"]["provenance"]["verified"])

    def test_inconsistent_inputs_fail_closed(self):
        cases = {
            "display file differs": lambda w: w.display.write_text(w.display.read_text() + "\n"),
            "events digest": lambda w: (w.dreceipt["events"].__setitem__("sha256", "1" * 64), w.save()),
            "source_snapshot": lambda w: (w.dreceipt.__setitem__("source_snapshot", "2" * 64), w.save()),
            "config_hash": lambda w: (w.dreceipt.__setitem__("config_hash", "x"), w.save()),
            "segments_by_status": lambda w: (w.receipt["summary"]["segments_by_status"].__setitem__(
                "candidate", 99), w.save()),
            "contacts": lambda w: (w.receipt["day_parity"].__setitem__("segment_contacts", 1), w.save()),
            "parity": lambda w: (w.receipt["day_parity"].__setitem__("equal", False), w.save()),
        }
        for name, mutate in cases.items():
            with self.subTest(name), tempfile.TemporaryDirectory() as tmp:
                w = World(tmp)
                mutate(w)
                with self.assertRaises(ValueError):
                    w.build()

    def test_extract_code_may_differ_from_the_gs07_run_and_both_are_recorded(self):
        # The extract necessarily runs newer code; the events digest is what binds it to the run.
        self.w.dreceipt["code_sha"] = "54cfde2"
        self.w.save()
        doc = self.w.build()
        self.assertEqual(doc["manifest"]["code_sha"], "f52bdd9")
        self.assertEqual(doc["manifest"]["display_code_sha"], "54cfde2")

    def test_malformed_records_fail_closed(self):
        def rewrite(w, fn):
            recs = [json.loads(l) for l in w.display.read_text().splitlines()]
            fn(recs)
            text = disp.display_text(recs)
            w.display.write_text(text)
            w.dreceipt["display"]["sha256"] = hashlib.sha256(text.encode()).hexdigest()
            w.save()
        cases = {
            "mmsi": lambda r: r[0]["participants"].__setitem__(0, "12"),
            "status": lambda r: r[0].__setitem__("status", "confirmed"),
            "port": lambda r: r[0].__setitem__("port_context", "far_from_port"),
            "separation": lambda r: r[0]["separation"].pop(),
            "closest": lambda r: r[0]["closest"]["a"].__setitem__("lat", 95.0),
            "minimum": lambda r: r[0].__setitem__("min_dist_m", r[0]["min_dist_m"] + 1),
            "key": lambda r: r[0].__setitem__("segment_key", "zz"),
            "duplicate key": lambda r: r[1].__setitem__("segment_key", r[0]["segment_key"]),
        }
        for name, fn in cases.items():
            with self.subTest(name), tempfile.TemporaryDirectory() as tmp:
                w = World(tmp)
                rewrite(w, fn)
                with self.assertRaises(ValueError):
                    w.build()

    def test_anchor_pins_the_committed_gs07_receipt(self):
        a = snap.ANCHOR
        self.assertEqual(a["gs07_receipt"], ROOT / "docs/gs07_silver_day_parity_yarn_run.json")
        self.assertEqual(sha(a["gs07_receipt"]), a["gs07_receipt_sha256"])

    def test_write_refuses_to_overwrite_unless_asked(self):
        doc = self.w.build()
        out = self.w.tmp / "u2.json"
        snap.write_snapshot(doc, out)
        with self.assertRaises(FileExistsError):
            snap.write_snapshot(doc, out)
        snap.write_snapshot(doc, out, overwrite=True)
        self.assertEqual(json.loads(out.read_text())["manifest"], doc["manifest"])


class TestCommittedDisplayRun(unittest.TestCase):
    """The reviewed YARN display run of 2024-01-02, committed verbatim with its saved status."""
    RECEIPT = ROOT / "docs/gs07_display_extract_yarn_run.json"
    STATUS = ROOT / "docs/gs07_display_extract_yarn_status.txt"
    GS07 = ROOT / "docs/gs07_silver_day_parity_yarn_run.json"

    def setUp(self):
        self.r = json.loads(self.RECEIPT.read_text())
        self.g = json.loads(self.GS07.read_text())

    def test_anchor_pins_the_committed_display_receipt(self):
        self.assertEqual(snap.ANCHOR["display_receipt"], self.RECEIPT)
        self.assertEqual(sha(self.RECEIPT), snap.ANCHOR["display_receipt_sha256"])

    def test_receipt_describes_exactly_the_reviewed_gs07_day(self):
        r, g = self.r, self.g
        self.assertEqual(r["status"], "gs07_display_ok_pair_with_yarn_status")
        self.assertEqual((r["master"], r["spark_version"], r["code_sha"]), ("yarn", "3.5.3", "54cfde2"))
        self.assertEqual(r["events"], {"count": g["events"]["count"], "sha256": g["events"]["sha256"]})
        self.assertEqual(r["segments_by_status"], g["summary"]["segments_by_status"])
        self.assertEqual(r["display"]["count"], g["events"]["count"])
        self.assertEqual(r["display"]["separation_points"], g["day_parity"]["segment_contacts"])
        self.assertEqual(r["selected_fixes"], g["selection"]["selected"])
        self.assertEqual(r["source_snapshot"], g["selection"]["source_snapshot"])
        for k in ("source_date", "config_hash", "region", "thresholds", "window_minutes", "input_positions"):
            self.assertEqual(r[k], g[k], k)
        self.assertTrue(r["display"]["contains_vessel_identifiers"])

    def test_receipt_is_identifier_free(self):
        text = self.RECEIPT.read_text()
        self.assertIsNone(re.search(r"\b\d{9}\b", text))  # no MMSI-like numbers
        for key in ('"participants"', '"closest"', '"lat"', '"lon"', '"mmsi"', '"separation"'):
            self.assertNotIn(key, text)

    def test_saved_status_is_the_receipts_application_and_succeeded(self):
        status = self.STATUS.read_text()
        self.assertIn(f"Application-Id : {self.r['application_id']}", status)
        self.assertIn("Application-Name : gs07-display-extract", status)
        self.assertIn("Final-State : SUCCEEDED", status)
        self.assertIn("State : FINISHED", status)


class TestBuildCli(unittest.TestCase):
    SCRIPT = ROOT / "scripts/build_close_pair_snapshot.py"

    def test_builds_unverified_snapshot_from_uncommitted_receipts_and_refuses_clobber(self):
        import subprocess
        with tempfile.TemporaryDirectory() as tmp:
            w = World(tmp)
            out = Path(tmp) / "u2.json"
            args = [sys.executable, str(self.SCRIPT), "--display", str(w.display),
                    "--display-receipt", str(w.dreceipt_path), "--gs07-receipt", str(w.receipt_path),
                    "--out", str(out), "--no-coastline", "--no-gap"]
            r = subprocess.run(args, capture_output=True, text=True, cwd=ROOT)
            self.assertEqual(r.returncode, 0, r.stderr)
            self.assertIn("UNVERIFIED", r.stdout)
            doc = json.loads(out.read_text())
            self.assertEqual(doc["data_provenance"], "UNVERIFIED_RUN")
            self.assertEqual(doc["manifest"]["page_size"], 500)  # ui_max_events
            r = subprocess.run(args, capture_output=True, text=True, cwd=ROOT)
            self.assertNotEqual(r.returncode, 0)
            self.assertIn("not written", r.stderr)

    def test_gap_run_is_loaded_through_the_u1_builder(self):
        import subprocess
        from test_ui_snapshot import standard_events, write_run
        with tempfile.TemporaryDirectory() as tmp:
            w = World(tmp)
            run = write_run(Path(tmp) / "runs", standard_events())
            out = Path(tmp) / "u2.json"
            r = subprocess.run([sys.executable, str(self.SCRIPT), "--display", str(w.display),
                                "--display-receipt", str(w.dreceipt_path), "--gs07-receipt",
                                str(w.receipt_path), "--gap-run", str(run), "--out", str(out),
                                "--no-coastline", "--source-manifest", "/nonexistent/_manifest.jsonl",
                                "--raw-dir", "/nonexistent"], capture_output=True, text=True, cwd=ROOT)
            self.assertEqual(r.returncode, 0, r.stderr)
            layer = json.loads(out.read_text())["layers"]["gap"]
            self.assertEqual(layer["status"], "loaded")
            self.assertEqual(layer["data_provenance"], "UNVERIFIED_RUN")  # hermetic: no raw files
            self.assertIn("gap layer", r.stdout)

    def test_default_gap_run_prefers_the_reviewed_pilot_over_a_newer_run(self):
        from unittest import mock
        from ghost_ships.ui import snapshot as u1
        from test_ui_snapshot import standard_events, write_run
        sys.path.insert(0, str(ROOT / "scripts"))
        import build_close_pair_snapshot as cli
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "q1_pilot"
            pilot = write_run(root, standard_events())
            newer = root / "run-99991231T000000Z"
            newer.mkdir()
            (newer / "events.jsonl").write_text((pilot / "events.jsonl").read_text() + "\n")
            anchor = dict(u1.PILOT_ANCHOR, events_sha256=sha(pilot / "events.jsonl"))
            with mock.patch.object(u1, "PILOT_ANCHOR", anchor):
                self.assertEqual(cli.pick_gap_run(root), (pilot, None))
            run, warning = cli.pick_gap_run(root)  # no run carries the reviewed digest
            self.assertEqual(run, newer)
            self.assertIn("not the reviewed pilot", warning)
            self.assertEqual(cli.pick_gap_run(Path(tmp) / "none")[0], None)

    def test_fails_nonzero_without_writing_on_inconsistent_inputs(self):
        import subprocess
        with tempfile.TemporaryDirectory() as tmp:
            w = World(tmp)
            w.display.write_text(w.display.read_text().replace('"candidate"', '"unknown"', 1))
            out = Path(tmp) / "u2.json"
            r = subprocess.run([sys.executable, str(self.SCRIPT), "--display", str(w.display),
                                "--display-receipt", str(w.dreceipt_path),
                                "--gs07-receipt", str(w.receipt_path), "--out", str(out),
                                "--no-coastline", "--no-gap"], capture_output=True, text=True, cwd=ROOT)
            self.assertEqual(r.returncode, 1)
            self.assertFalse(out.exists())


# ---- page -------------------------------------------------------------------------------------

def check_u2_page(html):
    for needed in ("provenance-banner", "NO SNAPSHOT LOADED", "PILOT_SAMPLE", "UNVERIFIED_RUN",
                   "data/u2_close_pairs.json", "Proximity only", "candidate for review",
                   "not a finding or a confirmed encounter", "port context: unknown",
                   "unknown (not scored)", "open / right-censored", "Limits:",
                   "f-detector", "f-status", "f-evidence", "t-from", "t-to", "page-prev", "page-next",
                   "separation-chart", "markers drawn", "No Global Fishing Watch data",
                   "f-coverage", "f-disposition", "reason"):
        if needed not in html:
            raise ValueError(f"page missing required element: {needed}")
    low = html.lower()
    # Proximity is all GS-07 measures: the page never names an activity, even to deny it
    # ("confirmed encounter" appears only in the required negation).
    for word in BANNED_WORDS + ("meeting", "meetings", "transfer", "transfers", "rendezvous",
                                "transshipment"):
        if re.search(rf"\b{word}\b", low):
            raise ValueError(f"page uses accusatory or interpretive language: {word}")
    for stem in BANNED_STEMS:
        if stem in low:
            raise ValueError(f"page uses accusatory language: {stem}")
    m = re.search(r"function drawMarkers\(\)\{(.*?)\nfunction ", html, re.S)
    if not m:
        raise ValueError("page missing drawMarkers")
    for shape in ("'line'", "'polyline'", "'path'", "'polygon'"):
        if shape in m.group(1):
            raise ValueError(f"markers must be observed fixes only, found {shape}")
    if "LAYERS = ['close_pair', 'gap']" not in html or "layer === 'gap'" not in html:
        raise ValueError("page must keep gap and close-pair layers as separate detectors")
    if "the other layer is never drawn" not in html:
        raise ValueError("page must state that only one layer (one day) is drawn at a time")
    return True


class TestU2Page(unittest.TestCase):
    def setUp(self):
        self.html = PAGE.read_text()

    def test_page_meets_honesty_requirements(self):
        self.assertTrue(check_u2_page(self.html))

    def test_rejects_interpretive_or_accusatory_copy(self):
        for extra in ("<p>a confirmed transfer at sea</p>", "<p>ships meeting</p>",
                      "<p>caught</p>", "<p>smuggling</p>"):
            with self.subTest(extra), self.assertRaisesRegex(ValueError, "language"):
                check_u2_page(self.html + extra)

    def test_rejects_a_drawn_path_between_fixes(self):
        bad = self.html.replace("// observed fixes only", "el('line', {}, g); // observed fixes only")
        self.assertNotEqual(bad, self.html)
        with self.assertRaisesRegex(ValueError, "observed fixes only"):
            check_u2_page(bad)

    def test_rejects_missing_banner_or_status_filter(self):
        for token in ("NO SNAPSHOT LOADED", "f-status"):
            with self.subTest(token), self.assertRaisesRegex(ValueError, "required element"):
                check_u2_page(self.html.replace(token, "x"))

    def test_default_view_is_candidates_and_other_statuses_are_selectable(self):
        load = re.search(r"fetch\(SNAPSHOT_URL\)(.*?)\.catch", self.html, re.S).group(1)
        self.assertIn("$('f-status').value = doc.manifest.default_status;", load)
        for status in ("candidate", "below_min_span", "unknown", "open"):
            self.assertIn(f"'{status}'", self.html)

    def test_page_does_not_claim_synthetic_full_year_or_gfw(self):
        self.assertNotIn("SYNTHETIC FIXTURE", self.html)
        self.assertNotIn("FULL 2024", self.html)


class TestStatusRecorded(unittest.TestCase):
    def test_gs17_in_progress_everywhere_and_not_claimed_as_u2(self):
        tasks = {t["id"]: t for t in json.loads((ROOT / "docs/tasks.json").read_text())}
        self.assertEqual(tasks["GS-17"]["status"], "in_progress")
        status = next(l for l in (ROOT / "docs/execution_board.md").read_text().splitlines()
                      if l.startswith("Status (from `tasks.json`)"))
        done, _, rest = status.partition("completed")
        self.assertNotIn("GS-17", done)
        self.assertIn("GS-17", rest.partition("in progress")[0])
        for doc in ("README.md", "docs/ui_plan.md", "docs/implementation_progress.md"):
            text = (ROOT / doc).read_text()
            self.assertIn("GS-17", text)
            self.assertRegex(text, r"[Nn]ot(\*\*)? U2 acceptance", doc)

    def test_default_snapshot_path_is_git_ignored(self):
        import subprocess
        r = subprocess.run(["git", "check-ignore", "-q", "dashboard/data/u2_close_pairs.json"], cwd=ROOT)
        self.assertEqual(r.returncode, 0, "the snapshot holds MMSIs and must be git-ignored")


# ---- browser ----------------------------------------------------------------------------------

SELFTEST = r"""
<script>
(function(){
  function run(){
    if (!doc) return setTimeout(run, 20);
    const out = {}, rows = () => [...document.querySelectorAll('#rows tr')];
    out.banner_red = document.getElementById('provenance-banner').classList.contains('error');
    out.banner_text = document.getElementById('provenance-banner').textContent;
    out.default_status = document.getElementById('f-status').value;
    out.default_rows = rows().length;
    out.default_markers = document.querySelectorAll('#map g.marker').length;
    out.markers_line = document.querySelectorAll('#map g.marker line, #map g.marker polyline, #map g.marker path').length;
    const r0 = rows()[0];
    r0.dispatchEvent(new MouseEvent('click', {bubbles:true}));
    out.marker_pressed = markers.get(r0.dataset.key).getAttribute('aria-pressed');
    const seg = all.find(e => e.segment_key === r0.dataset.key);
    out.chart_dots = document.querySelectorAll('#separation-chart circle.dot').length;
    out.n_contacts = seg.n_contacts;
    out.disclaimer = document.getElementById('detail').textContent.includes('not a finding or a confirmed encounter');
    out.unscored = document.getElementById('detail').textContent.includes('unknown (not scored)');
    const st = document.getElementById('f-status');
    out.by_status = {};
    for (const v of ['candidate', 'below_min_span', 'unknown', 'open', '']) {
      st.value = v; st.dispatchEvent(new Event('input'));
      out.by_status[v || 'all'] = filtered.length;
    }
    out.page_label_all = document.getElementById('page-label').textContent;
    document.getElementById('page-next').click();
    out.page_label_next = document.getElementById('page-label').textContent;
    out.markers_page2 = document.querySelectorAll('#map g.marker').length;
    out.layer_banner_cp = document.getElementById('provenance-banner').textContent;
    const det = document.getElementById('f-detector');
    out.gap_enabled = !det.querySelector('option[value="gap"]').disabled;
    if (out.gap_enabled) {
      det.value = 'gap'; det.dispatchEvent(new Event('input'));
      out.gap_banner = document.getElementById('provenance-banner').textContent;
      out.gap_banner_red = document.getElementById('provenance-banner').classList.contains('error');
      out.gap_rows = rows().length;
      out.gap_filters_shown = [...document.querySelectorAll('[data-layer]')].filter(n => !n.hidden).map(n => n.dataset.layer);
      out.gap_markers = document.querySelectorAll('#map g.marker').length;
      out.gap_marker_lines = document.querySelectorAll('#map g.marker line, #map g.marker polyline, #map g.marker path').length;
      out.gap_cp_markers = document.querySelectorAll('#map g.marker.cp').length;
      out.gap_unknown_rows = rows().filter(r => r.textContent.includes('unknown')).length;
      out.gap_reason_shown = rows().some(r => r.querySelector('td.reason') && r.querySelector('td.reason').textContent.trim() !== '');
      rows()[0].dispatchEvent(new MouseEvent('click', {bubbles:true}));
      out.gap_detail_limits = document.getElementById('detail').textContent.includes('Limits:');
      det.value = 'close_pair'; det.dispatchEvent(new Event('input'));
      out.back_rows = rows().length;
    }
    const inj = all.find(e => e.participants[0].includes('MARKUP'));
    if (inj) {
      st.value = ''; st.dispatchEvent(new Event('input'));
      while (!rows().some(r => r.dataset.key === inj.segment_key)) document.getElementById('page-next').click();
      rows().find(r => r.dataset.key === inj.segment_key).dispatchEvent(new MouseEvent('click', {bubbles:true}));
      out.inject_nodes = document.querySelectorAll('#detail b, #rows b').length;
      out.inject_text = document.getElementById('detail').textContent.includes('<b>BENIGN-MARKUP</b>');
    }
    const pre = document.createElement('pre'); pre.id = 'selftest'; pre.textContent = JSON.stringify(out);
    document.body.appendChild(pre);
  }
  run();
})();
</script>
"""


def find_chrome():
    from test_ui_u1 import find_chrome as f
    return f()


@unittest.skipUnless(find_chrome(), "no headless Chrome/Chromium available")
class TestBrowser(unittest.TestCase):
    def render(self, verified, page_size=500, tamper=None, gap=False):
        import functools
        import http.server
        import subprocess
        import threading
        with tempfile.TemporaryDirectory() as d:
            site = Path(d) / "site"
            (site / "data").mkdir(parents=True)
            (site / "u2_close_pairs.html").write_text(PAGE.read_text().replace("</body>", SELFTEST + "</body>"))
            w = World(Path(d))
            anchor = w.anchor()
            if not verified:
                anchor["gs07_receipt_sha256"] = "0" * 64
            gap_doc = None
            if gap:
                from ghost_ships.ui import snapshot as u1
                from test_ui_snapshot import standard_events, write_run
                gap_doc = u1.build_snapshot(write_run(Path(d) / "runs", standard_events()), max_events=500)
            doc = w.build(anchor=anchor, page_size=page_size, gap=gap_doc)
            if tamper:
                tamper(doc)  # a hand-edited snapshot file, past the builder's checks
            snap.write_snapshot(doc, site / "data/u2_close_pairs.json")
            handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(site))
            handler.log_message = lambda *a: None
            srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
            threading.Thread(target=srv.serve_forever, daemon=True).start()
            self.addCleanup(srv.server_close)
            self.addCleanup(srv.shutdown)
            url = f"http://127.0.0.1:{srv.server_address[1]}/u2_close_pairs.html"
            r = subprocess.run([find_chrome(), "--headless=new", "--disable-gpu", "--no-sandbox",
                                f"--user-data-dir={d}/profile", "--virtual-time-budget=5000",
                                "--dump-dom", url], capture_output=True, text=True, timeout=90)
            m = re.search(r'<pre id="selftest">(.*?)</pre>', r.stdout, re.S)
            self.assertIsNotNone(m, r.stderr[-2000:])
            return json.loads(m.group(1).replace("&quot;", '"').replace("&amp;", "&")
                              .replace("&lt;", "<").replace("&gt;", ">")), doc

    def test_unverified_keeps_red_banner_and_verified_does_not(self):
        out, _ = self.render(verified=False)
        self.assertTrue(out["banner_red"])
        self.assertTrue(out["banner_text"].startswith("Close pairs: 2024-01-02 — UNVERIFIED RUN"), out["banner_text"])
        out, _ = self.render(verified=True)
        self.assertFalse(out["banner_red"])
        self.assertTrue(out["banner_text"].startswith("Close pairs: 2024-01-02 — PILOT SAMPLE"), out["banner_text"])

    def test_candidates_by_default_every_status_reachable_and_fixes_only(self):
        out, doc = self.render(verified=False)
        counts = doc["manifest"]["segments_by_status"]
        self.assertEqual(out["default_status"], "candidate")
        self.assertEqual(out["default_rows"], counts["candidate"])
        self.assertEqual(out["default_markers"], counts["candidate"])
        self.assertEqual(out["markers_line"], 0)
        self.assertEqual(out["by_status"], {**counts, "all": sum(counts.values())})
        self.assertEqual(out["marker_pressed"], "true")
        self.assertEqual(out["chart_dots"], out["n_contacts"])
        self.assertTrue(out["disclaimer"])
        self.assertTrue(out["unscored"])

    def test_gap_layer_is_its_own_day_drawn_alone_with_unknowns_and_reasons(self):
        out, doc = self.render(verified=False, gap=True)
        gap = doc["layers"]["gap"]
        self.assertTrue(out["gap_enabled"])
        self.assertTrue(out["layer_banner_cp"].startswith("Close pairs: 2024-01-02"), out["layer_banner_cp"])
        self.assertTrue(out["gap_banner"].startswith("Q1 gaps: 2024-02-05"), out["gap_banner"])
        self.assertTrue(out["gap_banner_red"])  # this gap layer is UNVERIFIED_RUN: red, on its own terms
        self.assertEqual(out["gap_rows"], len(gap["events"]))
        self.assertEqual(out["gap_markers"], sum(e["geometry"] is not None for e in gap["events"]))
        self.assertEqual((out["gap_marker_lines"], out["gap_cp_markers"]), (0, 0))
        self.assertEqual(set(out["gap_filters_shown"]), {"gap"})  # close-pair filters hidden
        self.assertGreater(out["gap_unknown_rows"], 0)
        self.assertTrue(out["gap_reason_shown"])
        self.assertTrue(out["gap_detail_limits"])
        # Back on close pairs, the earlier "all statuses" choice is kept (the self-test set it).
        self.assertEqual(out["back_rows"], doc["manifest"]["segments_in_snapshot"])

    def test_gap_option_disabled_without_a_gap_layer(self):
        out, _ = self.render(verified=False)
        self.assertFalse(out["gap_enabled"])

    def test_paging_never_draws_more_than_the_cap(self):
        out, doc = self.render(verified=False, page_size=1)
        n = doc["manifest"]["segments_in_snapshot"]
        self.assertEqual(out["page_label_all"], f"page 1 of {n} · rows 1–1 of {n}")
        self.assertEqual(out["page_label_next"], f"page 2 of {n} · rows 2–2 of {n}")
        self.assertEqual(out["markers_page2"], 1)

    def test_snapshot_values_render_as_text_not_markup(self):
        def tamper(doc):
            doc["segments"][0]["participants"][0] = "<b>BENIGN-MARKUP</b>"
            doc["segments"][0]["closest"]["a"]["mmsi"] = "<b>BENIGN-MARKUP</b>"
        out, _ = self.render(verified=False, tamper=tamper)
        self.assertEqual(out["inject_nodes"], 0)
        self.assertTrue(out["inject_text"])


if __name__ == "__main__":
    unittest.main()
