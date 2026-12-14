"""Development-output adapters, exercised with real detector code on fixtures."""
import hashlib
import json
from pathlib import Path
import unittest

from ghost_ships.validation.development import inventory
from ghost_ships.detectors import coverage_gaps as q1, close_pairs as q2, close_pairs_day as day, identity_evidence as q3
from ghost_ships.detectors.q1_pilot import load_thresholds

CFG = load_thresholds(Path(__file__).resolve().parents[1] / "configs/config.yaml")
SNAP = "a" * 64
START = 1704153600


def payload(rows):
    return ("\n".join(json.dumps(row, sort_keys=True) for row in rows) + "\n").encode()


class DevelopmentInventory(unittest.TestCase):
    def check(self, rows, detector, **overrides):
        blob = payload(rows)
        args = dict(detector=detector, source_snapshot=SNAP,
                    config_hash=q1.config_hash(q1._params(CFG)),
                    expected_sha256=hashlib.sha256(blob).hexdigest(), max_records=20)
        args.update(overrides)
        return inventory(blob, **args)

    def events(self):
        return q1.detect([q1.Receipt("367000001", START, 40.5, -74),
                          q1.Receipt("367000001", START+7200, 40.5, -74)], CFG,
                         window_start=START, window_end=START+86400,
                         available_days={"2024-01-02"}, source_snapshot=SNAP)

    def test_q1_preserves_unknown_and_censored_without_inventing_labels(self):
        rows = self.events()
        result = self.check(rows, "gs06")
        self.assertEqual(result["count"], len(rows))
        self.assertEqual(sum(result["by_status"].values()), len(rows))
        self.assertIn("censored", result["by_status"])
        self.assertEqual(result["by_coverage"], {"unknown": len(rows)})
        for item, row in zip(result["units"], rows):
            self.assertEqual(item["canonical_event_id"], row["event_id"])
            self.assertEqual(item["evidence"], row)
            self.assertIsNone(item["fragment_group"])
        self.assertEqual(result["status"], "development_inventory_not_review_sample")

    def test_q2_segments_get_private_references_not_canonical_event_ids(self):
        fixes = [q2.Fix(m, START+t, 40.5, -74, .2, f"{m}-{t}", source_snapshot=SNAP)
                 for m in ("367000001", "367000002") for t in (0, 60, 120)]
        run = day.run_day(fixes, q2.ClosePairParams.from_config(CFG), START, window_s=3600)
        rows = [day.segment_record(s) for s in run["segments"]]
        result = self.check(rows, "gs07")
        self.assertGreater(result["count"], 0)
        self.assertEqual(result, self.check(rows, "gs07"))
        self.assertTrue(all(u["canonical_event_id"] is None for u in result["units"]))
        self.assertTrue(all(u["review_ref"].startswith("gs07-artifact:") for u in result["units"]))

    def test_changed_artifact_snapshot_or_config_fails_closed(self):
        rows = self.events()
        for kw in (dict(expected_sha256="b"*64), dict(source_snapshot="b"*64), dict(config_hash="b"*16)):
            with self.subTest(kw=kw), self.assertRaises(ValueError):
                self.check(rows, "gs06", **kw)

    def test_duplicate_events_and_size_limit_are_not_silently_dropped(self):
        rows = self.events()
        with self.assertRaises(ValueError):
            self.check(rows+rows[:1], "gs06")
        with self.assertRaises(ValueError):
            self.check(rows, "gs06", max_records=1)

    def test_invalid_status_is_not_classified_as_unflagged(self):
        rows = self.events()
        rows[0]["status"] = "not_a_status"
        with self.assertRaises(ValueError):
            self.check(rows, "gs06")

    def test_q1_month_digest_uses_the_upstream_canonical_event_order(self):
        rows = self.events()
        encoded = "".join(json.dumps(r, sort_keys=True) + "\n"
                          for r in sorted(rows, key=q1.event_sort_key)).encode()
        expected = hashlib.sha256(encoded).hexdigest()
        reversed_blob = ("\n".join(json.dumps(r, separators=(",", ":"))
                                   for r in reversed(rows)) + "\n").encode()
        args = dict(detector="gs06", source_snapshot=SNAP,
                    config_hash=q1.config_hash(q1._params(CFG)), expected_sha256=expected,
                    max_records=20, digest_mode="gs06-canonical")
        result = inventory(reversed_blob, **args)
        self.assertEqual(result["receipt_sha256"], expected)
        self.assertEqual(result["artifact_sha256"], hashlib.sha256(reversed_blob).hexdigest())
        with self.assertRaises(ValueError):
            inventory(reversed_blob, **dict(args, digest_mode="bytes"))
        changed = json.loads(reversed_blob.splitlines()[0])
        changed["coverage_status"] = "supported"
        with self.assertRaises(ValueError):
            inventory(payload([changed] + rows[:1]), **args)

    def test_q1_receipt_canonical_digest_is_distinct_from_file_bytes(self):
        from scripts.q1_yarn_parity import _canonical_sha
        rows = self.events()
        blob = ("\n".join(json.dumps(r, separators=(",", ":")) for r in reversed(rows))+"\n").encode()
        digest = _canonical_sha(sorted(rows, key=q1.event_sort_key))
        self.assertNotEqual(digest, hashlib.sha256(blob).hexdigest())
        result = inventory(blob, detector="gs06", source_snapshot=SNAP,
                           config_hash=q1.config_hash(q1._params(CFG)),
                           expected_sha256=digest, digest_mode="gs06-canonical", max_records=20)
        self.assertEqual(result["receipt_sha256"], digest)
        self.assertEqual(result["artifact_sha256"], hashlib.sha256(blob).hexdigest())

    def test_q3_identity_evidence_uses_real_detector_output_and_rejects_duplicates(self):
        dig = "d" * 64
        base = dict(source_snapshot=SNAP, source_file="ais-2024-01-02.csv.zst", source_sha256=dig,
                    date="2024-01-02", source_date="2024-01-02", schema_version="1",
                    sog_knots=5.0, qc_flags=[], same_time_conflict=False, duplicate_multiplicity=1)
        pos = [
            dict(base, mmsi="367000001", event_time_utc="2024-01-02T00:00:00Z", latitude=40.5, longitude=-74.0, source_row_key="1"*64),
            dict(base, mmsi="367000001", event_time_utc="2024-01-02T00:00:00Z", latitude=40.5, longitude=-74.0, source_row_key="2"*64),
            dict(base, mmsi="367000001", event_time_utc="2024-01-02T00:01:00Z", latitude=41.5, longitude=-74.0, source_row_key="3"*64),
        ]
        out = q3.check_identity_evidence(pos, q3.params_from_config(CFG), max_records=10,
                                         window=("2024-01-02T00:00:00Z", "2024-01-03T00:00:00Z"))
        rows = [dict(rec, evidence_kind=kind)
                for kind in ("duplicates", "conflicts", "speed_edges", "isolated_jumps", "multi_track", "split_patterns")
                for rec in out[kind]]
        self.assertGreater(len(rows), 0)
        result = self.check(rows, "gs08")
        self.assertEqual(result["count"], len(rows))
        self.assertEqual(result["by_coverage"], {})
        self.assertEqual([u["review_ref"] for u in result["units"]], [f"gs08:{r['event_id']}" for r in rows])
        self.assertEqual([u["canonical_event_id"] for u in result["units"]], [r["event_id"] for r in rows])
        with self.assertRaises(ValueError):
            self.check(rows + rows[:1], "gs08")
        with self.assertRaises(ValueError):
            self.check([dict(rows[0], evidence_kind="duplicate")], "gs08")
        speed_row = next(r for r in rows if r["evidence_kind"] == "speed_edges")
        with self.assertRaises(ValueError):
            self.check([dict(speed_row, status="bogus_status")], "gs08")
