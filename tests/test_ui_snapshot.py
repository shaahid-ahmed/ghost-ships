"""GS-12 U1: bounded, manifest-backed UI snapshot built from a real Q1 pilot run directory.

Synthetic run directories only; no network, no raw AIS.
"""
from datetime import datetime, timezone
import hashlib
import io
import json
from pathlib import Path
import struct
import sys
import tempfile
import unittest
from unittest import mock
import zipfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.detectors import coverage_gaps as cg  # noqa: E402
from ghost_ships.detectors import q1_pilot as q1  # noqa: E402
from ghost_ships.ui import snapshot as snap  # noqa: E402

EVAL = "2024-02-05"
REGION = q1.Region("test_box", south=40.0, west=-74.5, north=41.0, east=-73.5, margin_km=10)
SNAPSHOT = "c" * 64
BASELINE = ["2024-01-08", "2024-01-15", "2024-01-22", "2024-01-29"]


def _epoch(day, hour):
    return int(datetime.strptime(f"{day}T{hour:02d}", "%Y-%m-%dT%H").replace(tzinfo=timezone.utc).timestamp())


def event(n, *, day=EVAL, status="final", coverage="supported", pts=((40.5, -74.0), (40.6, -74.1)),
          reasons=(), hour=1, snapshot=SNAPSHOT):
    # Identity and evidence refs exactly as coverage_gaps._event derives them.
    mmsi, t0, t1 = f"36700{n:04d}", _epoch(day, hour), _epoch(day, hour + 2)
    ident = hashlib.sha256(json.dumps(["gaps", "gs06-oracle-0.2", "00172a02a29e41bf", snapshot,
                                       [mmsi], t0]).encode()).hexdigest()[:32]
    geometry = None if pts is None else {"type": "MultiPoint",
                                         "coordinates": [[lon, lat] for lat, lon in pts]}
    return {
        "event_id": ident if status == "final" else None,
        "alert_id": None if status == "final" else ident,
        "schema_version": "0.1.0", "detector": "gaps", "detector_version": "gs06-oracle-0.2",
        "config_hash": "00172a02a29e41bf", "source_snapshot": snapshot, "run_id": None,
        "participants": [mmsi],
        "window_start": f"{day}T{hour:02d}:00:00Z",
        "window_end": None if status == "censored" else f"{day}T{hour + 2:02d}:00:00Z",
        "event_date": day, "geometry": geometry, "status": status, "coverage_status": coverage,
        "evidence_refs": [f"heard_at:{mmsi}:{t0}"] + ([] if status == "censored" else [f"heard_at:{mmsi}:{t1}"]),
        "evidence": {"duration_minutes": 120.0, "endpoint_separation_km": 0.05,
                     "reasons": list(reasons)},
        "triage_score": None,
        "limitations": cg.LIMITS + ("" if geometry else snap.NO_LOCATION_SUFFIX),
        "observed_at": None, "emitted_at": None,
    }


def standard_events(snapshot=SNAPSHOT):
    s = snapshot
    return [
        event(1, coverage="supported", hour=3, snapshot=s),
        event(2, coverage="unknown", reasons=["sparse_peers"], hour=1, snapshot=s),
        event(3, pts=((40.5, -74.0), (41.5, -74.0)), hour=2, snapshot=s),  # endpoint outside core
        event(4, pts=None, reasons=["endpoint_conflict"], hour=4, snapshot=s),  # conflict
        event(5, pts=None, hour=5, snapshot=s),                            # no endpoint position
        event(6, status="censored", coverage="unknown", pts=None, hour=6, snapshot=s),
        event(7, day="2024-01-29", hour=7, snapshot=s),                    # baseline day
        event(8, day="2024-01-29", status="censored", pts=None, hour=8, snapshot=s),
    ]


def write_run(root, events, *, mutate_summary=None, source_sha256=None, snapshot=SNAPSHOT):
    run = Path(root) / "run-20261204T000000Z"
    run.mkdir(parents=True)
    with open(run / "events.jsonl", "w") as fh:
        for e in events:
            fh.write(json.dumps(e, sort_keys=True) + "\n")
    summary = {
        "scope": {"eval_date": EVAL, "baseline_dates": BASELINE,
                  "available_days": [EVAL], "note": "one evaluation day, one region",
                  "region": {"name": REGION.name, "south": REGION.south, "west": REGION.west,
                             "north": REGION.north, "east": REGION.east,
                             "margin_km": REGION.margin_km}},
        "detector_version": "gs06-oracle-0.2", "config_hash": "00172a02a29e41bf",
        "source_snapshot": snapshot, "receipts_loaded": 1000, "events_total": len(events),
        "in_study": q1.summarize(events, REGION, EVAL), "runtime_seconds": 1.0,
        "run_dir": str(run),
    }
    if source_sha256 is not None:
        summary["input"] = {"source_sha256": source_sha256}
    if mutate_summary:
        mutate_summary(summary)
    (run / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
    return run


def verified_world(root):
    """A run whose source chain verifies: raw bytes -> ingest manifest -> summary -> expected."""
    root = Path(root)
    raw = root / "raw"
    raw.mkdir(parents=True)
    hashes, rows = {}, []
    for day in BASELINE + [EVAL]:
        data = f"synthetic bytes for {day}".encode()
        (raw / f"ais-{day}.csv.zst").write_bytes(data)
        hashes[day] = hashlib.sha256(data).hexdigest()
        rows.append({"date": day, "status": "complete", "sha256": hashes[day],
                     "url": f"https://noaaocm.blob.core.windows.net/ais/csv2/csv2024/ais-{day}.csv.zst"})
    manifest = raw / "_manifest.jsonl"
    manifest.write_text("".join(json.dumps(r) + "\n" for r in rows))
    snapshot = q1.source_snapshot_id(hashes)
    run = write_run(root / "runs", standard_events(snapshot), source_sha256=hashes, snapshot=snapshot)
    expected = root / "q1_pilot_summary.json"
    doc = json.loads((run / "summary.json").read_text())
    doc.pop("run_dir")
    expected.write_text(json.dumps(doc))
    anchor = {"summary_sha256": hashlib.sha256(expected.read_bytes()).hexdigest(),
              "events_sha256": hashlib.sha256((run / "events.jsonl").read_bytes()).hexdigest()}
    return {"run": run, "source_manifest": manifest, "raw_dir": raw, "expected_summary": expected,
            "hashes": hashes, "anchor": anchor}


def trust_world(w):
    """Let a synthetic world stand in for the committed pilot: both the path and the pinned digests."""
    return [mock.patch.object(snap, "TRUSTED_SUMMARY", w["expected_summary"]),
            mock.patch.object(snap, "PILOT_ANCHOR", w["anchor"])]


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

    def test_unverified_run_is_never_labelled_real(self):
        # PR #33 review: a self-consistent synthetic run must not be called real NOAA AIS.
        doc = self.build()
        self.assertEqual(doc["data_provenance"], "UNVERIFIED_RUN")
        self.assertTrue(doc["banner"].startswith("UNVERIFIED RUN"))
        self.assertNotIn("real NOAA", doc["banner"])
        self.assertNotIn("PILOT SAMPLE", doc["banner"])
        self.assertIn(EVAL, doc["banner"])
        self.assertIn(REGION.name, doc["banner"])
        self.assertFalse(doc["manifest"]["provenance"]["verified"])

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


class TestProvenance(unittest.TestCase):
    """PR #33 review: the real-data label is bound to a verified source hash chain."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.w = verified_world(self.tmp.name)
        # The synthetic chain plays the committed pilot only through these patches.
        for patcher in trust_world(self.w):
            patcher.start()
            self.addCleanup(patcher.stop)

    def build(self, **over):
        kw = {k: self.w[k] for k in ("source_manifest", "raw_dir", "expected_summary")}
        kw.update(over)
        return snap.build_snapshot(self.w["run"], max_events=500, **kw)

    def assert_unverified(self, doc, check):
        p = doc["manifest"]["provenance"]
        self.assertFalse(p["verified"], p)
        self.assertEqual(doc["data_provenance"], "UNVERIFIED_RUN")
        self.assertNotIn("real NOAA", doc["banner"])
        self.assertTrue(p["checks"][check].startswith(("fail", "not checked")), p["checks"])

    def test_full_chain_verifies_and_labels_pilot(self):
        doc = self.build()
        p = doc["manifest"]["provenance"]
        self.assertTrue(p["verified"], p)
        self.assertTrue(all(v == "pass" for v in p["checks"].values()), p)
        self.assertEqual(doc["data_provenance"], "PILOT_SAMPLE")
        self.assertTrue(doc["banner"].startswith(f"PILOT SAMPLE (1 evaluation day {EVAL}, region test_box)"))
        self.assertIn("real NOAA AIS", doc["banner"])
        self.assertIn("4 baseline days", doc["banner"])
        self.assertEqual(p["source_sha256"], self.w["hashes"])

    def test_nothing_supplied_is_not_checked(self):
        doc = snap.build_snapshot(self.w["run"], max_events=500)
        self.assert_unverified(doc, "ingest_manifest")
        self.assertEqual(doc["manifest"]["provenance"]["checks"]["raw_files"], "not checked")

    def test_raw_bytes_changed(self):
        (self.w["raw_dir"] / f"ais-{EVAL}.csv.zst").write_bytes(b"different")
        self.assert_unverified(self.build(), "raw_files")

    def test_raw_file_missing(self):
        (self.w["raw_dir"] / f"ais-{BASELINE[0]}.csv.zst").unlink()
        self.assert_unverified(self.build(), "raw_files")

    def test_manifest_sha_mismatch_or_incomplete_or_foreign_url(self):
        rows = [json.loads(x) for x in self.w["source_manifest"].read_text().splitlines()]
        for field, val in (("sha256", "0" * 64), ("status", "failed"),
                           ("url", f"https://example.com/ais-{EVAL}.csv.zst")):
            bad = [dict(r, **{field: val}) if r["date"] == EVAL else r for r in rows]
            m = Path(self.tmp.name) / f"m-{field}.jsonl"
            m.write_text("".join(json.dumps(r) + "\n" for r in bad))
            with self.subTest(field=field):
                self.assert_unverified(self.build(source_manifest=m), "ingest_manifest")

    def test_latest_manifest_row_wins(self):
        with open(self.w["source_manifest"], "a") as fh:
            fh.write(json.dumps({"date": EVAL, "status": "failed", "sha256": None, "url": None}) + "\n")
        self.assert_unverified(self.build(), "ingest_manifest")

    def test_missing_manifest_file(self):
        self.assert_unverified(self.build(source_manifest=Path(self.tmp.name) / "none.jsonl"),
                               "ingest_manifest")

    def test_snapshot_must_recompute_from_source_hashes(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        run = write_run(tmp.name, standard_events(), source_sha256=self.w["hashes"])  # cccc snapshot
        doc = snap.build_snapshot(run, max_events=500, source_manifest=self.w["source_manifest"],
                                  raw_dir=self.w["raw_dir"], expected_summary=self.w["expected_summary"])
        self.assert_unverified(doc, "source_snapshot")

    def test_summary_without_source_hashes(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        doc = snap.build_snapshot(write_run(tmp.name, standard_events()), max_events=500,
                                  source_manifest=self.w["source_manifest"], raw_dir=self.w["raw_dir"],
                                  expected_summary=self.w["expected_summary"])
        self.assert_unverified(doc, "source_hashes")

    def test_source_hashes_must_cover_exactly_the_run_days(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        hashes = {k: v for k, v in self.w["hashes"].items() if k != BASELINE[0]}
        sid = q1.source_snapshot_id(hashes)
        run = write_run(tmp.name, standard_events(sid), source_sha256=hashes, snapshot=sid)
        doc = snap.build_snapshot(run, max_events=500, source_manifest=self.w["source_manifest"],
                                  raw_dir=self.w["raw_dir"], expected_summary=self.w["expected_summary"])
        self.assert_unverified(doc, "source_hashes")

    def test_must_match_expected_pilot_run(self):
        exp = json.loads(self.w["expected_summary"].read_text())
        for key, val in (("events_total", exp["events_total"] + 1), ("config_hash", "ffff"),
                         ("source_snapshot", "e" * 64)):
            p = Path(self.tmp.name) / f"exp-{key}.json"
            p.write_text(json.dumps(dict(exp, **{key: val})))
            with self.subTest(key=key):
                self.assert_unverified(self.build(expected_summary=p), "expected_pilot")


    def test_overridden_expected_summary_is_never_verified(self):
        # PR #33 re-review: a caller-supplied chain that is internally consistent everywhere
        # (bytes, manifest, hashes, an identical expected summary at another path) is not real data.
        copy = Path(self.tmp.name) / "my_expected.json"
        copy.write_text(self.w["expected_summary"].read_text())
        doc = self.build(expected_summary=copy)
        self.assert_unverified(doc, "trusted_summary")
        self.assertEqual(doc["manifest"]["provenance"]["checks"]["expected_pilot"], "pass")

    def test_trusted_summary_defaults_to_the_committed_pilot(self):
        mock.patch.stopall()
        self.assertEqual(snap.TRUSTED_SUMMARY, ROOT / "docs/q1_pilot_summary.json")
        committed = json.loads(snap.TRUSTED_SUMMARY.read_text())
        self.assertEqual(len(committed["input"]["source_sha256"]), 5)

    def test_synthetic_chain_fails_against_the_committed_pilot(self):
        mock.patch.stopall()
        doc = self.build(expected_summary=ROOT / "docs/q1_pilot_summary.json")
        self.assert_unverified(doc, "expected_pilot")
        self.assertEqual(doc["manifest"]["provenance"]["checks"]["trusted_summary"], "pass")


    def test_pinned_digests_match_the_committed_pilot(self):
        mock.patch.stopall()
        self.assertEqual(hashlib.sha256(snap.TRUSTED_SUMMARY.read_bytes()).hexdigest(),
                         snap.PILOT_ANCHOR["summary_sha256"])
        self.assertTrue(all(snap._hex64(v) for v in snap.PILOT_ANCHOR.values()))

    def test_trusted_path_with_replaced_content_is_not_verified(self):
        # PR #33 re-review 3: synthetic bytes written to the trusted path must not authorize a run.
        mock.patch.stopall()
        with mock.patch.object(snap, "TRUSTED_SUMMARY", self.w["expected_summary"]):
            doc = self.build()  # real pinned digests, synthetic content at the trusted path
        self.assert_unverified(doc, "trusted_summary")
        self.assertEqual(doc["manifest"]["provenance"]["checks"]["expected_pilot"], "pass")

    def test_edited_trusted_content_is_not_verified(self):
        exp = json.loads(self.w["expected_summary"].read_text())
        self.w["expected_summary"].write_text(json.dumps(exp, indent=1))  # same facts, other bytes
        self.assert_unverified(self.build(), "trusted_summary")

    def test_event_end_and_endpoint_edits_are_not_verified(self):
        # PR #33 re-review 3 reproduction: move an endpoint_outside_core event's second endpoint,
        # shift window_end by an hour and make the end ref match. Ids and counts still reconcile.
        path = self.w["run"] / "events.jsonl"
        evs = [json.loads(x) for x in path.read_text().splitlines()]
        e = evs[2]
        self.assertEqual(snap.disposition(e, REGION, EVAL), "endpoint_outside_core")
        t1 = int(e["evidence_refs"][1].rsplit(":", 1)[1]) + 3600
        e["geometry"]["coordinates"][1] = [-73.8, 41.6]
        e["window_end"] = datetime.fromtimestamp(t1, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        e["evidence_refs"][1] = f"heard_at:{e['participants'][0]}:{t1}"
        path.write_text("".join(json.dumps(x, sort_keys=True) + "\n" for x in evs))
        doc = self.build()  # still builds: the edit is self-consistent ...
        self.assert_unverified(doc, "pinned_events")  # ... but it is not the reviewed run
        self.assertNotIn("source chain verified", doc["banner"])


class TestEventProvenance(unittest.TestCase):
    """PR #33 re-review: every event's identity, refs and geometry are bound to what the detector emits."""

    def build(self, events):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        return snap.build_snapshot(write_run(tmp.name, events), max_events=500)

    def assert_rejected(self, mutate, pattern, i=0):
        # A valid run whose events.jsonl is then edited, as a tampered run directory would be.
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        evs = standard_events()
        run = write_run(tmp.name, evs)
        mutate(evs[i])
        (run / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in evs))
        with self.assertRaisesRegex(ValueError, pattern):
            snap.build_snapshot(run, max_events=500)

    def test_fixture_matches_detector_output(self):
        e = cg._event("367000001", (_epoch(EVAL, 1), (40.5, -74.0)), (_epoch(EVAL, 3), (40.6, -74.1)),
                      {}, "00172a02a29e41bf", SNAPSHOT, "final", "supported", {})
        f = event(1, hour=1)
        for k in ("event_id", "alert_id", "participants", "evidence_refs", "window_start",
                  "window_end", "event_date", "geometry", "limitations"):
            self.assertEqual(f[k], e[k], k)
        snap._check_event(e)  # the detector's own output passes the snapshot checks

    def test_forged_or_altered_evidence_refs(self):
        for refs in (["forged-source-reference"], [], lambda r: r[:1], lambda r: r + r[-1:],
                     lambda r: [r[0].replace(":367", ":999"), r[1]],
                     lambda r: [r[0], r[1][:-1] + "9"]):
            with self.subTest(refs=refs):
                self.assert_rejected(lambda e: e.update(evidence_refs=refs(e["evidence_refs"])
                                     if callable(refs) else refs), "evidence_refs")

    def test_event_id_must_derive_from_run_inputs(self):
        self.assert_rejected(lambda e: e.update(event_id="0" * 32), "event id")
        self.assert_rejected(lambda e: e.update(alert_id=e["event_id"], event_id=None), "event id")

    def test_censored_event_cannot_carry_geometry(self):
        # The pilot summarizer ignores censored geometry, so the snapshot must reject it.
        bad = {"type": "MultiPoint", "coordinates": [["<b>BENIGN-MARKUP</b>", 1]]}
        self.assertEqual(standard_events()[5]["status"], "censored")
        self.assert_rejected(lambda e: e.update(geometry=bad, limitations=cg.LIMITS), "geometry", i=5)
        good = {"type": "MultiPoint", "coordinates": [[-74.0, 40.5], [-74.1, 40.6]]}
        self.assert_rejected(lambda e: e.update(geometry=good, limitations=cg.LIMITS), "censored", i=5)

    def test_geometry_schema(self):
        for geom in ({"type": "Point", "coordinates": [-74.0, 40.5]},
                     {"type": "MultiPoint", "coordinates": [[-74.0, 40.5]]},
                     {"type": "MultiPoint", "coordinates": [["-74.0", 40.5], [-74.1, 40.6]]},
                     {"type": "MultiPoint", "coordinates": [[True, 40.5], [-74.1, 40.6]]},
                     {"type": "MultiPoint", "coordinates": [[float("nan"), 40.5], [-74.1, 40.6]]},
                     {"type": "MultiPoint", "coordinates": [[-74.0, 95.0], [-74.1, 40.6]]},
                     {"type": "MultiPoint", "coordinates": [[-74.0, 40.5, 0], [-74.1, 40.6]]},
                     {"type": "MultiPoint", "coordinates": [[-74.0, 40.5], [-74.1, 40.6]], "x": "<i>"}):
            with self.subTest(geom=geom):
                self.assert_rejected(lambda e: e.update(geometry=geom), "geometry")

    def test_window_and_status_consistency(self):
        self.assert_rejected(lambda e: e.update(window_start="2024-02-05 01:00"), "window")
        self.assert_rejected(lambda e: e.update(event_date="2024-02-04"), "event_date")
        self.assert_rejected(lambda e: e.update(window_end="2024-02-05T03:00:00Z"), "window", i=5)
        self.assert_rejected(lambda e: e.update(participants=["<b>1</b>"]), "participants")


class TestLimitations(unittest.TestCase):
    """PR #33 review: limits text must be the detector's own caveat, never a replacement."""

    def build(self, events):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        return snap.build_snapshot(write_run(tmp.name, events), max_events=500)

    def test_rejects_replaced_or_altered_limits(self):
        for text in ("No limitations. Verified genuine behavior.", cg.LIMITS + " Verified.",
                     cg.LIMITS[:-1], ""):
            evs = standard_events()
            evs[0]["limitations"] = text
            with self.subTest(text=text), self.assertRaisesRegex(ValueError, "limitations"):
                self.build(evs)

    def test_location_suffix_must_match_geometry(self):
        evs = standard_events()
        evs[0]["limitations"] = cg.LIMITS + snap.NO_LOCATION_SUFFIX   # has geometry
        with self.assertRaisesRegex(ValueError, "limitations"):
            self.build(evs)
        evs = standard_events()
        evs[4]["limitations"] = cg.LIMITS                              # no geometry
        with self.assertRaisesRegex(ValueError, "limitations"):
            self.build(evs)

    def test_only_the_gap_detector_is_accepted(self):
        evs = standard_events()
        evs[0]["detector"] = "encounters"
        with self.assertRaisesRegex(ValueError, "detector"):
            self.build(evs)

    def test_suffix_matches_what_the_detector_emits(self):
        # Guards drift between this module and coverage_gaps._event.
        e = cg._event("367000001", (0, (40.5, -74.0)), None, {}, "h", "s", "censored", "unknown", {})
        self.assertEqual(e["limitations"], cg.LIMITS + snap.NO_LOCATION_SUFFIX)
        e = cg._event("367000001", (0, (40.5, -74.0)), (60, (40.5, -74.0)), {}, "h", "s",
                      "final", "supported", {})
        self.assertEqual(e["limitations"], cg.LIMITS)
