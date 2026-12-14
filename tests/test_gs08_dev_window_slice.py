"""Tests for scripts/gs08_dev_window_slice.py: filtering an already-produced GS-08 run's
events.jsonl/receipt.json down to a bounded development window."""
import importlib.util
import json
import pathlib
import sys
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location(
    "gs08_dev_window_slice", ROOT / "scripts" / "gs08_dev_window_slice.py")
mod = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(mod)


def rec(kind, mmsi, **fields):
    return dict(evidence_kind=kind, mmsi=mmsi, event_id=f"{kind}-{mmsi}-{fields}", **fields)


class Gs08DevWindowSliceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.start = "2024-01-02T00:00:00Z"
        self.end = "2024-01-02T01:00:00Z"

    def run_slice(self, records, receipt=None):
        events_path = self.tmp / "events.jsonl"
        receipt_path = self.tmp / "receipt.json"
        events_path.write_text("".join(json.dumps(r) + "\n" for r in records))
        receipt_path.write_text(json.dumps(receipt or {
            "application_id": "app-1", "source_snapshots": ["snap"],
            "detector": "gs08_identity_evidence", "detector_version": "v0",
            "config_hash": "hash1", "thresholds": {"t": 1}, "limitations": ["lim"],
        }))
        out_events = self.tmp / "out-events.jsonl"
        out_receipt = self.tmp / "out-receipt.json"
        rc = mod.main(["--events", str(events_path), "--receipt", str(receipt_path),
                       "--window-start", self.start, "--window-end", self.end,
                       "--out-events", str(out_events), "--out-receipt", str(out_receipt)])
        self.assertEqual(rc, 0)
        kept = [json.loads(l) for l in out_events.read_text().splitlines() if l]
        summary = json.loads(out_receipt.read_text())
        return kept, summary

    def test_duplicate_in_window_kept(self):
        kept, _ = self.run_slice([rec("duplicates", "1", time="2024-01-02T00:30:00Z")])
        self.assertEqual(len(kept), 1)

    def test_duplicate_outside_window_dropped(self):
        kept, _ = self.run_slice([rec("duplicates", "1", time="2024-01-02T05:00:00Z")])
        self.assertEqual(kept, [])

    def test_window_end_is_exclusive(self):
        kept, _ = self.run_slice([rec("duplicates", "1", time=self.end)])
        self.assertEqual(kept, [])

    def test_window_start_is_inclusive(self):
        kept, _ = self.run_slice([rec("duplicates", "1", time=self.start)])
        self.assertEqual(len(kept), 1)

    def test_speed_edge_straddling_boundary_dropped(self):
        kept, _ = self.run_slice([rec("speed_edges", "1", time_from="2024-01-02T00:59:00Z",
                                       time_to="2024-01-02T01:05:00Z")])
        self.assertEqual(kept, [])

    def test_speed_edge_fully_inside_kept(self):
        kept, _ = self.run_slice([rec("speed_edges", "1", time_from="2024-01-02T00:10:00Z",
                                       time_to="2024-01-02T00:12:00Z")])
        self.assertEqual(len(kept), 1)

    def test_isolated_jump_neighbour_time_outside_drops_record(self):
        kept, _ = self.run_slice([rec("isolated_jumps", "1", time="2024-01-02T00:20:00Z",
                                       neighbour_times=["2024-01-02T00:19:00Z",
                                                        "2024-01-02T01:30:00Z"])])
        self.assertEqual(kept, [])

    def test_isolated_jump_neighbours_inside_kept(self):
        kept, _ = self.run_slice([rec("isolated_jumps", "1", time="2024-01-02T00:20:00Z",
                                       neighbour_times=["2024-01-02T00:19:00Z",
                                                        "2024-01-02T00:21:00Z"])])
        self.assertEqual(len(kept), 1)

    def test_multi_track_episode_end_outside_drops_record(self):
        kept, _ = self.run_slice([rec("multi_track", "1", episode_start="2024-01-02T00:05:00Z",
                                       episode_end="2024-01-02T02:00:00Z")])
        self.assertEqual(kept, [])

    def test_split_pattern_one_track_outside_drops_record(self):
        kept, _ = self.run_slice([rec("split_patterns", "1", tracks=[
            {"start": "2024-01-02T00:05:00Z", "end": "2024-01-02T00:40:00Z"},
            {"start": "2024-01-02T00:45:00Z", "end": "2024-01-02T02:00:00Z"},
        ])])
        self.assertEqual(kept, [])

    def test_split_pattern_all_tracks_inside_kept(self):
        kept, _ = self.run_slice([rec("split_patterns", "1", tracks=[
            {"start": "2024-01-02T00:05:00Z", "end": "2024-01-02T00:10:00Z"},
            {"start": "2024-01-02T00:20:00Z", "end": "2024-01-02T00:30:00Z"},
        ])])
        self.assertEqual(len(kept), 1)

    def test_output_sorted_by_mmsi_then_event_id(self):
        records = [rec("duplicates", "9", time="2024-01-02T00:05:00Z"),
                   rec("duplicates", "1", time="2024-01-02T00:06:00Z")]
        kept, _ = self.run_slice(records)
        self.assertEqual([r["mmsi"] for r in kept], ["1", "9"])

    def test_summary_carries_parent_provenance_and_recomputed_counts(self):
        records = [rec("duplicates", "1", time="2024-01-02T00:05:00Z"),
                   rec("duplicates", "2", time="2024-01-02T05:00:00Z")]  # dropped
        _, summary = self.run_slice(records)
        self.assertEqual(summary["parent_application_id"], "app-1")
        self.assertEqual(summary["source_snapshots"], ["snap"])
        self.assertEqual(summary["config_hash"], "hash1")
        self.assertEqual(summary["parent_total_records"], 2)
        self.assertEqual(summary["counts"]["records_kept"], 1)
        self.assertEqual(summary["counts"]["records_kept_by_kind"]["duplicates"], 1)
        self.assertEqual(summary["population"], "development")
        self.assertTrue(summary["events"]["contains_vessel_identifiers"])
        self.assertEqual(summary["events"]["count"], 1)

    def test_event_digest_matches_written_file(self):
        import hashlib
        kept, summary = self.run_slice([rec("duplicates", "1", time="2024-01-02T00:05:00Z")])
        written = (self.tmp / "out-events.jsonl").read_text()
        self.assertEqual(summary["events"]["sha256"], hashlib.sha256(written.encode()).hexdigest())

    def test_refuses_to_overwrite_existing_output(self):
        events_path = self.tmp / "events.jsonl"
        receipt_path = self.tmp / "receipt.json"
        events_path.write_text(json.dumps(rec("duplicates", "1", time="2024-01-02T00:05:00Z")) + "\n")
        receipt_path.write_text(json.dumps({"application_id": "a"}))
        out_events = self.tmp / "out-events.jsonl"
        out_events.write_text("already here")
        out_receipt = self.tmp / "out-receipt.json"
        rc = mod.main(["--events", str(events_path), "--receipt", str(receipt_path),
                       "--window-start", self.start, "--window-end", self.end,
                       "--out-events", str(out_events), "--out-receipt", str(out_receipt)])
        self.assertEqual(rc, 1)

    def test_rejects_window_start_not_before_end(self):
        events_path = self.tmp / "events.jsonl"
        receipt_path = self.tmp / "receipt.json"
        events_path.write_text("")
        receipt_path.write_text(json.dumps({"application_id": "a"}))
        rc = mod.main(["--events", str(events_path), "--receipt", str(receipt_path),
                       "--window-start", self.end, "--window-end", self.start,
                       "--out-events", str(self.tmp / "oe.jsonl"),
                       "--out-receipt", str(self.tmp / "or.json")])
        self.assertEqual(rc, 1)


if __name__ == "__main__":
    unittest.main()
