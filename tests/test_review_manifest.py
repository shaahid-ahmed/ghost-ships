"""Synthetic protocol metadata only; these tests never open a holdout."""
from copy import deepcopy
import json
from pathlib import Path
import tempfile
import unittest

from ghost_ships.validation import manifest


def request():
    return {
        "protocol": {
            "id": "synthetic-v1", "detector_version": "fixture-v1",
            "source_snapshot": "a" * 64,
            "rubric": "Review the apparent AIS pattern, not intent.",
            "reason_codes": ["observed", "sparse"],
            "reviewers": ["reviewer-a", "reviewer-b"],
            "confidence": 0.95, "unseen_vessels": True,
            "slices": {
                "calibration": {"start": "2024-01-01T00:00:00Z", "end": "2024-02-01T00:00:00Z", "region": "fixture"},
                "holdout": {"start": "2024-03-01T00:00:00Z", "end": "2024-04-01T00:00:00Z", "region": "fixture"},
            },
        },
        "units": [
            {"id": "c", "group": "c", "vessels": ["v0"], "slice": "calibration", "stratum": "flagged:unknown"},
            {"id": "h", "group": "h", "vessels": ["v1"], "slice": "holdout", "stratum": "flagged:unknown"},
            {"id": "u", "group": "u", "vessels": ["v2"], "slice": "holdout", "stratum": "unflagged:unknown"},
        ],
        "allocations": {"flagged:unknown": 50, "unflagged:unknown": 50},
    }


def config():
    return {"validation": {"sampling_seed": 2024, "reviewers_per_event": 2,
                           "holdout_flagged_sample_per_detector": 50,
                           "holdout_unflagged_sample_per_detector": 50,
                           "promotion_min_adjudicable": None,
                           "promotion_max_interval_width": None}}


class ReviewManifest(unittest.TestCase):
    def test_unset_policy_blocks_draw_without_inventing_thresholds(self):
        result = manifest.prepare(request(), config())
        self.assertEqual(result["status"], "blocked")
        self.assertIsNone(result["draw"])
        self.assertIn("promotion_min_adjudicable", result["blockers"])
        self.assertIn("promotion_max_interval_width", result["blockers"])

    def test_ready_metadata_is_reproducible_but_not_a_freeze_approval(self):
        cfg = config()
        cfg["validation"].update(promotion_min_adjudicable=2, promotion_max_interval_width=0.5)
        result = manifest.prepare(request(), cfg)
        self.assertEqual(result["status"], "ready_for_owner_review")
        self.assertEqual(result["draw"]["flagged:unknown"]["shortfall"], 49)
        self.assertEqual(result["draw"]["unflagged:unknown"]["ids"], ["u"])
        permuted = request()
        permuted["units"].reverse()
        self.assertEqual(result, manifest.prepare(permuted, cfg))
        cfg["validation"]["sampling_seed"] += 1
        self.assertNotEqual(result["fingerprint"], manifest.prepare(request(), cfg)["fingerprint"])

    def test_fragment_and_unseen_vessel_leakage_fail(self):
        for key, value in (("group", "c"), ("vessels", ["v0"])):
            req = request()
            req["units"][1][key] = value
            with self.assertRaises(ValueError):
                manifest.prepare(req, config())

    def test_frame_membership_and_planned_allocations_cannot_silently_change(self):
        for mutate in (
            lambda r: r["units"][1].update(stratum="absent"),
            lambda r: r["allocations"].update({"flagged:unknown": 49}),
            lambda r: r["units"].append(deepcopy(r["units"][1])),
            lambda r: r["units"][1].update(label="pattern_supported"),
        ):
            req = request()
            mutate(req)
            with self.assertRaises(ValueError):
                manifest.prepare(req, config())

    def test_reviewers_windows_and_provenance_must_be_explicit(self):
        for key, value in (("reviewers", ["a", "a"]), ("source_snapshot", "unknown"),
                           ("confidence", float("nan")), ("unseen_vessels", "yes")):
            req = request()
            req["protocol"][key] = value
            with self.assertRaises(ValueError):
                manifest.prepare(req, config())
        req = request()
        req["protocol"]["slices"]["holdout"]["start"] = "2024-03-01"
        with self.assertRaises(ValueError):
            manifest.prepare(req, config())

    def test_manifest_cannot_be_overwritten_and_changes_are_detected(self):
        record = manifest.prepare(request(), config())
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "private.json"
            manifest.save(record, path)
            self.assertEqual(manifest.read(path), record)
            with self.assertRaises(FileExistsError):
                manifest.save(record, path)
            changed = json.loads(path.read_text())
            changed["request"]["protocol"]["rubric"] = "changed after review"
            path.write_text(json.dumps(changed))
            with self.assertRaises(ValueError):
                manifest.read(path)
