"""GS-12 U1: bounded, manifest-backed UI snapshot built from a real Q1 pilot run directory.

Synthetic run directories only; no network, no raw AIS.
"""
import hashlib
import io
import json
from pathlib import Path
import struct
import sys
import tempfile
import unittest
import zipfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.detectors import q1_pilot as q1  # noqa: E402
from ghost_ships.ui import snapshot as snap  # noqa: E402

EVAL = "2024-02-05"
REGION = q1.Region("test_box", south=40.0, west=-74.5, north=41.0, east=-73.5, margin_km=10)
SNAPSHOT = "c" * 64
LIMITS = "Candidate for review only. The route between the endpoints is unobserved."


def event(n, *, day=EVAL, status="final", coverage="supported", pts=((40.5, -74.0), (40.6, -74.1)),
          reasons=(), hour=1):
    ident = hashlib.sha256(str(n).encode()).hexdigest()[:32]
    geometry = None if pts is None else {"type": "MultiPoint",
                                         "coordinates": [[lon, lat] for lat, lon in pts]}
    return {
        "event_id": ident if status == "final" else None,
        "alert_id": None if status == "final" else ident,
        "schema_version": "0.1.0", "detector": "gaps", "detector_version": "gs06-oracle-0.2",
        "config_hash": "00172a02a29e41bf", "source_snapshot": SNAPSHOT, "run_id": None,
        "participants": [f"36700{n:04d}"],
        "window_start": f"{day}T{hour:02d}:00:00Z",
        "window_end": None if status == "censored" else f"{day}T{hour + 2:02d}:00:00Z",
        "event_date": day, "geometry": geometry, "status": status, "coverage_status": coverage,
        "evidence_refs": [f"heard_at:36700{n:04d}:0"],
        "evidence": {"duration_minutes": 120.0, "endpoint_separation_km": 0.05,
                     "reasons": list(reasons)},
        "triage_score": None,
        "limitations": LIMITS + ("" if geometry else " No single location: an endpoint is missing."),
        "observed_at": None, "emitted_at": None,
    }


def standard_events():
    return [
        event(1, coverage="supported", hour=3),
        event(2, coverage="unknown", reasons=["sparse_peers"], hour=1),
        event(3, pts=((40.5, -74.0), (41.5, -74.0)), hour=2),            # endpoint outside core
        event(4, pts=None, reasons=["endpoint_conflict"], hour=4),        # no geometry, conflict
        event(5, pts=None, hour=5),                                       # no endpoint position
        event(6, status="censored", coverage="unknown", pts=None, hour=6),
        event(7, day="2024-01-29", hour=7),                               # baseline day
        event(8, day="2024-01-29", status="censored", pts=None, hour=8),
    ]


def write_run(root, events, *, mutate_summary=None):
    run = Path(root) / "run-20261204T000000Z"
    run.mkdir(parents=True)
    with open(run / "events.jsonl", "w") as fh:
        for e in events:
            fh.write(json.dumps(e, sort_keys=True) + "\n")
    summary = {
        "scope": {"eval_date": EVAL, "baseline_dates": ["2024-01-08", "2024-01-15", "2024-01-22",
                                                        "2024-01-29"],
                  "available_days": [EVAL], "note": "one evaluation day, one region",
                  "region": {"name": REGION.name, "south": REGION.south, "west": REGION.west,
                             "north": REGION.north, "east": REGION.east,
                             "margin_km": REGION.margin_km}},
        "detector_version": "gs06-oracle-0.2", "config_hash": "00172a02a29e41bf",
        "source_snapshot": SNAPSHOT, "receipts_loaded": 1000, "events_total": len(events),
        "in_study": q1.summarize(events, REGION, EVAL), "runtime_seconds": 1.0,
        "run_dir": str(run),
    }
    if mutate_summary:
        mutate_summary(summary)
    (run / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
    return run


def shp_zip(lines):
    """Minimal ESRI shapefile (PolyLine, type 3) inside a zip, enough for the reader."""
    records = b""
    for i, pts in enumerate(lines, 1):
        content = struct.pack("<i4d2i", 3, 0, 0, 0, 0, 1, len(pts)) + struct.pack("<i", 0)
        content += b"".join(struct.pack("<2d", x, y) for x, y in pts)
        records += struct.pack(">2i", i, len(content) // 2) + content
    header = struct.pack(">7i", 9994, 0, 0, 0, 0, 0, (100 + len(records)) // 2)
    header += struct.pack("<2i8d", 1000, 3, 0, 0, 0, 0, 0, 0, 0, 0)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("ne_10m_coastline.shp", header + records)
    return buf.getvalue()


class _RunCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def build(self, events=None, **kw):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        run = write_run(tmp.name, standard_events() if events is None else events,
                        mutate_summary=kw.pop("mutate_summary", None))
        return snap.build_snapshot(run, max_events=kw.pop("max_events", 500), **kw)


class TestBuild(_RunCase):

    def test_provenance_and_scope_are_stated(self):
        doc = self.build()
        self.assertEqual(doc["data_provenance"], "PILOT_SAMPLE")
        self.assertIn("PILOT SAMPLE", doc["banner"])
        self.assertIn(EVAL, doc["banner"])
        self.assertIn(REGION.name, doc["banner"])
        self.assertIn("4 baseline days", doc["banner"])
        self.assertNotIn("SYNTHETIC", doc["banner"])

    def test_only_evaluation_day_events_load_and_every_event_is_accounted_for(self):
        doc = self.build()
        m = doc["manifest"]
        self.assertEqual(m["events_in_run"], 8)
        self.assertEqual(m["dispositions"], {"in_study": 2, "endpoint_outside_core": 1,
                                             "endpoint_conflict": 1, "no_endpoint_position": 1,
                                             "censored": 1, "other_day": 1,
                                             "censored_other_day": 1})
        self.assertEqual(sum(m["dispositions"].values()), m["events_in_run"])
        self.assertEqual(m["not_loaded"], {"other_day": 1, "censored_other_day": 1})
        self.assertEqual(m["events_in_snapshot"], 6)
        self.assertEqual(len(doc["events"]), 6)
        self.assertTrue(all(e["event_date"] == EVAL for e in doc["events"]))

    def test_unknown_and_censored_are_never_dropped(self):
        doc = self.build()
        self.assertIn("unknown", {e["coverage_status"] for e in doc["events"]})
        self.assertIn("censored", {e["status"] for e in doc["events"]})

    def test_marker_count_is_events_with_geometry(self):
        doc = self.build()
        with_geo = [e for e in doc["events"] if e["geometry"] is not None]
        self.assertEqual(doc["manifest"]["markers"], len(with_geo))
        self.assertEqual(doc["manifest"]["markers"], 3)

    def test_events_carry_disposition_and_are_ordered(self):
        doc = self.build()
        keys = [(e["window_start"], e["event_id"] or e["alert_id"]) for e in doc["events"]]
        self.assertEqual(keys, sorted(keys))
        self.assertEqual({e["disposition"] for e in doc["events"]},
                         {"in_study", "endpoint_outside_core", "endpoint_conflict",
                          "no_endpoint_position", "censored"})

    def test_cap_truncates_deterministically_and_says_so(self):
        doc = self.build(max_events=4)
        m = doc["manifest"]
        self.assertEqual((m["cap"], m["truncated"], m["omitted"], m["events_in_snapshot"]),
                         (4, True, 2, 4))
        self.assertEqual(len(doc["events"]), 4)
        self.assertEqual(m["markers"], sum(e["geometry"] is not None for e in doc["events"]))
        self.assertIn("first 4 of 6", doc["banner"])
        full = self.build()
        self.assertEqual(doc["events"], full["events"][:4])

    def test_uncapped_build_is_not_marked_truncated(self):
        m = self.build()["manifest"]
        self.assertEqual((m["truncated"], m["omitted"]), (False, 0))

    def test_rejects_non_positive_cap(self):
        for cap in (0, -1, None, 2.5, True):
            with self.subTest(cap=cap), self.assertRaises(ValueError):
                self.build(max_events=cap)

    def test_manifest_binds_inputs(self):
        tmp = Path(self.tmp.name)
        run = write_run(tmp, standard_events())
        doc = snap.build_snapshot(run, max_events=500)
        m = doc["manifest"]
        self.assertEqual(m["run_id"], run.name)
        self.assertEqual(m["source_snapshot"], SNAPSHOT)
        self.assertEqual(m["events_sha256"],
                         hashlib.sha256((run / "events.jsonl").read_bytes()).hexdigest())
        self.assertEqual(m["summary_sha256"],
                         hashlib.sha256((run / "summary.json").read_bytes()).hexdigest())
        self.assertEqual((m["detector_version"], m["config_hash"]),
                         ("gs06-oracle-0.2", "00172a02a29e41bf"))


class TestFailClosed(_RunCase):
    def test_event_count_mismatch(self):
        def bump(s):
            s["events_total"] += 1
        with self.assertRaisesRegex(ValueError, "events_total"):
            self.build(mutate_summary=bump)

    def test_in_study_reconciliation_mismatch(self):
        def tamper(s):
            s["in_study"]["final_by_coverage"]["supported"] += 1
        with self.assertRaisesRegex(ValueError, "in_study"):
            self.build(mutate_summary=tamper)

    def test_foreign_source_snapshot(self):
        evs = standard_events()
        evs[0]["source_snapshot"] = "d" * 64
        with self.assertRaisesRegex(ValueError, "source_snapshot"):
            self.build(evs)

    def test_mixed_detector_version_or_config(self):
        for key, val in (("detector_version", "gs06-oracle-0.1"), ("config_hash", "ffff")):
            evs = standard_events()
            evs[1][key] = val
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, key):
                self.build(evs)

    def test_event_without_limitations(self):
        evs = standard_events()
        evs[0]["limitations"] = "  "
        with self.assertRaisesRegex(ValueError, "limitations"):
            self.build(evs)

    def test_missing_run_files(self):
        with self.assertRaises(FileNotFoundError):
            snap.build_snapshot(Path(self.tmp.name) / "nope", max_events=10)


class TestCoastline(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.zip = Path(self.tmp.name) / "ne_10m_coastline.zip"

    def test_reads_and_clips_polylines_to_view(self):
        far = [(10.0, 10.0), (11.0, 11.0)]
        crossing = [(-75.5, 40.5), (-74.4, 40.5), (-74.0, 40.6), (-72.0, 40.6)]
        self.zip.write_bytes(shp_zip([far, crossing]))
        view = snap.view_box(REGION)
        lines = snap.coastline_lines(self.zip, view)
        self.assertEqual(len(lines), 1)
        # Inside points kept plus one neighbour on each side so the line reaches the frame.
        self.assertEqual(lines[0], [[-75.5, 40.5], [-74.4, 40.5], [-74.0, 40.6], [-72.0, 40.6]])

    def test_view_box_is_region_plus_margin(self):
        v = snap.view_box(REGION)
        self.assertLess(v["south"], REGION.south)
        self.assertGreater(v["north"], REGION.north)
        self.assertLess(v["west"], REGION.west)
        self.assertGreater(v["east"], REGION.east)
        self.assertTrue(REGION.in_margin(v["south"] + 1e-9, v["west"] + 1e-9))

    def test_basemap_attributed_when_present_and_explained_when_absent(self):
        self.zip.write_bytes(shp_zip([[(-74.4, 40.5), (-74.0, 40.6)]]))
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        run = write_run(tmp.name, standard_events())
        doc = snap.build_snapshot(run, max_events=500, coastline=self.zip)
        self.assertIn("Natural Earth", doc["basemap"]["attribution"])
        self.assertEqual(len(doc["basemap"]["lines"]), 1)
        bare = snap.build_snapshot(run, max_events=500)
        self.assertEqual(bare["basemap"]["lines"], [])
        self.assertIn("not loaded", bare["basemap"]["note"])

    def test_rejects_non_polyline_shapefile(self):
        data = bytearray(shp_zip([[(-74.4, 40.5), (-74.0, 40.6)]]))
        with zipfile.ZipFile(io.BytesIO(bytes(data))) as z:
            raw = bytearray(z.read("ne_10m_coastline.shp"))
        raw[32:36] = struct.pack("<i", 5)  # polygon
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            z.writestr("x.shp", bytes(raw))
        self.zip.write_bytes(buf.getvalue())
        with self.assertRaisesRegex(ValueError, "PolyLine"):
            snap.coastline_lines(self.zip, snap.view_box(REGION))


class TestWrite(unittest.TestCase):
    def test_write_refuses_to_overwrite_and_round_trips(self):
        with tempfile.TemporaryDirectory() as d:
            run = write_run(d, standard_events())
            doc = snap.build_snapshot(run, max_events=500)
            out = Path(d) / "out" / "u1_snapshot.json"
            snap.write_snapshot(doc, out)
            self.assertEqual(json.loads(out.read_text()), doc)
            with self.assertRaises(FileExistsError):
                snap.write_snapshot(doc, out)
            snap.write_snapshot(doc, out, overwrite=True)


if __name__ == "__main__":
    unittest.main()
