"""GS-06 bounded real-data runner: raw daily files -> Q1 reference detector. Synthetic files only."""
from datetime import datetime, timezone
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.detectors import q1_pilot as q1  # noqa: E402
from ghost_ships.ingest.validation import HEADER  # noqa: E402

REGION = q1.Region("test", south=40.0, west=-74.5, north=41.0, east=-73.5, margin_km=10)


def row(mmsi, ts, lat, lon):
    vals = dict.fromkeys(HEADER, "")
    vals.update(mmsi=mmsi, base_date_time=ts, latitude=lat, longitude=lon, transceiver="A")
    return ",".join(str(vals[h]) for h in HEADER)


def write_zst(path, rows):
    plain = path.with_suffix("")
    plain.write_text("\r\n".join([",".join(HEADER)] + rows) + "\r\n")
    subprocess.run(["zstd", "-qf", str(plain), "-o", str(path)], check=True)
    plain.unlink()
    return path


def ts(day, h, m, s=0):
    return f"{day} {h:02d}:{m:02d}:{s:02d}"


@unittest.skipUnless(shutil.which("zstd"), "zstd CLI required")
class TestLoading(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())

    def test_focal_rows_are_kept_anywhere_and_without_position_on_the_eval_day(self):
        ev = write_zst(self.tmp / "ais-2024-02-05.csv.zst", [
            row("367000001", ts("2024-02-05", 9, 0), 40.5, -74.0),     # in core -> focal
            row("367000001", ts("2024-02-05", 10, 0), "", ""),          # heard, no position
            row("367000001", ts("2024-02-05", 11, 0), 30.0, -80.0),     # far away, still the focal track
            row("367000002", ts("2024-02-05", 9, 0), 30.0, -80.0),      # never in region -> dropped
        ])
        stats = {}
        rx = q1.load_receipts(ev, [], REGION, stats)
        self.assertEqual(sorted((r.mmsi, r.t) for r in rx)[:3],
                         [("367000001", q1.epoch(ts("2024-02-05", h, 0))) for h in (9, 10, 11)])
        self.assertNotIn("367000002", {r.mmsi for r in rx})
        self.assertEqual(stats["focal_vessels"], 1)

    def test_baseline_days_keep_only_positioned_rows_near_the_region(self):
        base = write_zst(self.tmp / "ais-2024-01-29.csv.zst", [
            row("367000003", ts("2024-01-29", 9, 0), 40.5, -74.0),
            row("367000004", ts("2024-01-29", 9, 0), 40.5, -73.45),    # just outside core, inside margin
            row("367000005", ts("2024-01-29", 9, 0), 35.0, -74.0),     # far
            row("367000006", ts("2024-01-29", 9, 0), "", ""),           # no position: no peer value
        ])
        ev = write_zst(self.tmp / "ais-2024-02-05.csv.zst", [row("367000001", ts("2024-02-05", 9, 0), 40.5, -74.0)])
        rx = q1.load_receipts(ev, [base], REGION, {})
        self.assertEqual({r.mmsi for r in rx}, {"367000001", "367000003", "367000004"})

    def test_invalid_mmsi_and_time_are_counted_not_used(self):
        ev = write_zst(self.tmp / "ais-2024-02-05.csv.zst", [
            row("36700000X", ts("2024-02-05", 9, 0), 40.5, -74.0),
            row("367000001", "2024-02-05T09:00:00", 40.5, -74.0),
            row("367000001", "2024-02-05 99:00:00", 40.5, -74.0),   # right shape, impossible time
            row("367000001", ts("2024-02-06", 0, 1), 40.5, -74.0),  # valid time, wrong source day
            row("367000001", ts("2024-02-05", 9, 5), 40.5, -74.0)])
        stats = {}
        rx = q1.load_receipts(ev, [], REGION, stats)
        self.assertEqual(len(rx), 1)
        self.assertEqual(stats["rows_invalid_mmsi"], 1)
        self.assertEqual(stats["rows_invalid_time"], 2)
        self.assertEqual(stats["rows_outside_source_date"], 1)

    def test_wrong_header_fails_closed(self):
        bad = self.tmp / "ais-2024-02-05.csv.zst"
        (self.tmp / "x.csv").write_text("a,b\r\n1,2\r\n")
        subprocess.run(["zstd", "-qf", str(self.tmp / "x.csv"), "-o", str(bad)], check=True)
        with self.assertRaisesRegex(ValueError, "header"):
            q1.load_receipts(bad, [], REGION, {})


    def test_truncated_file_fails_instead_of_returning_partial_data(self):
        good = write_zst(self.tmp / "ais-2024-02-05.csv.zst",
                         [row(f"3670{i:05d}", ts("2024-02-05", (i // 60) % 24, i % 60), 40.5, -74.0)
                          for i in range(30000)])  # several zstd blocks: header decodes, tail is cut
        data = good.read_bytes()
        good.write_bytes(data[: len(data) - 8])
        with self.assertRaisesRegex(ValueError, "decoder failed"):
            q1.load_receipts(good, [], REGION, {})

@unittest.skipUnless(shutil.which("zstd"), "zstd CLI required")
class TestRun(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.cfg = q1.load_thresholds(ROOT / "configs/config.yaml")

    def busy_day(self, day, focal_gap):
        rows = []
        for i in range(8):  # 8 peers every 5 minutes, 08:00-14:00
            for minute in range(8 * 60, 14 * 60, 5):
                rows.append(row(f"36710{i:04d}", ts(day, minute // 60, minute % 60), 40.5 + 0.001 * i, -74.0))
        if focal_gap:
            for minute in list(range(9 * 60, 10 * 60 + 1)) + list(range(12 * 60, 13 * 60)):
                rows.append(row("367000001", ts(day, minute // 60, minute % 60), 40.5, -74.0))
        return rows

    def hashes(self, days, salt="0"):
        return {d: (salt + d.replace("-", "")).ljust(64, "a")[:64] for d in days}

    def make_days(self):
        days = ["2024-01-08", "2024-01-15", "2024-01-22", "2024-01-29"]
        base = [write_zst(self.tmp / f"ais-{d}.csv.zst", self.busy_day(d, False)) for d in days]
        ev = write_zst(self.tmp / "ais-2024-02-05.csv.zst", self.busy_day("2024-02-05", True))
        return ev, base, days + ["2024-02-05"]

    def test_end_to_end_focal_only_gap_in_busy_area_is_supported(self):
        ev, base, days = self.make_days()
        summary = q1.run(ev, base, REGION, self.cfg, available_days=set(days), out_root=self.tmp / "gold",
                         source_hashes=self.hashes(days))
        self.assertEqual(summary["in_study"]["final_by_coverage"], {"supported": 1})
        self.assertEqual(summary["scope"]["eval_date"], "2024-02-05")
        text = json.dumps({k: v for k, v in summary.items() if k != "run_dir"})
        ids = ["367000001"] + [f"36710{i:04d}" for i in range(8)]
        self.assertFalse([m for m in ids if m in text], "the aggregate summary must not contain vessel identifiers")

    def test_missing_baseline_day_makes_the_result_unknown(self):
        ev, base, days = self.make_days()
        summary = q1.run(ev, base, REGION, self.cfg, available_days=set(days) - {"2024-01-08"},
                         out_root=self.tmp / "gold", source_hashes=self.hashes(days))
        self.assertEqual(summary["in_study"]["final_by_coverage"], {"unknown": 1})
        self.assertEqual(summary["in_study"]["unknown_reasons"], {"insufficient_baseline": 1})

    def test_each_run_gets_a_new_directory(self):
        ev, base, days = self.make_days()
        a = q1.run(ev, base, REGION, self.cfg, available_days=set(days), out_root=self.tmp / "gold",
                   source_hashes=self.hashes(days))
        b = q1.run(ev, base, REGION, self.cfg, available_days=set(days), out_root=self.tmp / "gold",
                   source_hashes=self.hashes(days))
        self.assertNotEqual(a["run_dir"], b["run_dir"])
        self.assertTrue((Path(a["run_dir"]) / "events.jsonl").exists())


    def test_snapshot_identity_binds_validated_source_hashes(self):
        ev, base, days = self.make_days()
        a = q1.run(ev, base, REGION, self.cfg, available_days=set(days), out_root=self.tmp / "gold",
                   source_hashes=self.hashes(days))
        b = q1.run(ev, base, REGION, self.cfg, available_days=set(days), out_root=self.tmp / "gold",
                   source_hashes=self.hashes(days, salt="1"))
        self.assertRegex(a["source_snapshot"], r"^[0-9a-f]{64}$")
        self.assertNotEqual(a["source_snapshot"], b["source_snapshot"])
        self.assertEqual(a["input"]["source_sha256"], self.hashes(days))
        ids = lambda s: {json.loads(l)["event_id"] for l in (Path(s["run_dir"]) / "events.jsonl").read_text().splitlines()} - {None}
        self.assertTrue(ids(a) and ids(a).isdisjoint(ids(b)))

    def test_missing_source_hash_fails_closed(self):
        ev, base, days = self.make_days()
        with self.assertRaisesRegex(ValueError, "source hash"):
            q1.run(ev, base, REGION, self.cfg, available_days=set(days), out_root=self.tmp / "gold",
                   source_hashes=self.hashes(days[1:]))

    def test_every_event_is_accounted_for_exactly_once(self):
        ev, base, days = self.make_days()
        s = q1.run(ev, base, REGION, self.cfg, available_days=set(days), out_root=self.tmp / "gold",
                   source_hashes=self.hashes(days))
        disp = s["in_study"]
        total = (sum(disp["final_by_coverage"].values()) + sum(disp["excluded"].values())
                 + disp["censored_on_eval_day"] + disp["censored_other_day"])
        self.assertEqual(total, s["events_total"])
        saved = (Path(s["run_dir"]) / "events.jsonl").read_text().splitlines()
        self.assertEqual(len(saved), s["events_total"])

class TestStudyFilter(unittest.TestCase):
    def ev(self, date="2024-02-05", status="final", coords=((-74.0, 40.5), (-74.0, 40.6)), cov="supported"):
        geom = {"type": "MultiPoint", "coordinates": [list(c) for c in coords]} if coords else None
        return {"event_date": date, "status": status, "geometry": geom, "coverage_status": cov,
                "participants": ["367000009"],
                "evidence": {"reasons": [], "duration_minutes": 90}}

    def test_only_eval_day_gaps_with_both_endpoints_in_core_are_counted(self):
        events = [self.ev(), self.ev(date="2024-01-29"), self.ev(coords=((-74.0, 40.5), (-73.0, 40.5))),
                  self.ev(coords=None, cov="unknown"), self.ev(status="censored", coords=None, cov="unknown")]
        s = q1.summarize(events, REGION, "2024-02-05")
        self.assertEqual(s["final_by_coverage"], {"supported": 1})
        self.assertEqual(s["excluded"], {"other_day": 1, "endpoint_outside_core": 1, "no_endpoint_position": 1})
        self.assertEqual(s["censored_on_eval_day"], 1)
        self.assertEqual(s["censored_other_day"], 0)

    def test_summary_refuses_to_lose_events(self):
        with self.assertRaisesRegex(ValueError, "accounted"):
            q1.summarize([self.ev(status="mystery")], REGION, "2024-02-05")


    def test_summary_describes_movement_and_vessel_concentration_without_ids(self):
        e1 = self.ev(); e1["participants"] = ["367000001"]; e1["evidence"]["endpoint_separation_km"] = 0.0
        e2 = self.ev(); e2["participants"] = ["367000001"]; e2["evidence"]["endpoint_separation_km"] = 0.4
        e3 = self.ev(); e3["participants"] = ["367000002"]; e3["evidence"]["endpoint_separation_km"] = 5.0
        s = q1.summarize([e1, e2, e3], REGION, "2024-02-05")
        self.assertEqual(s["endpoint_separation_km"]["supported"], {"<0.1": 1, "0.1-1": 1, "1-10": 1})
        self.assertEqual(s["vessels"]["supported"], {"distinct": 2, "max_gaps_one_vessel": 2})
        self.assertNotIn("367", json.dumps(s))

if __name__ == "__main__":
    unittest.main()
