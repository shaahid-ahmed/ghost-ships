"""Pinned evidence test for gs09_file_replay_seam_run.json.

The committed receipt records the first end-to-end bounded file-replay →
GS-06 seam finalization pipeline run on real GS-05 silver ``heard_at`` rows
(500 MMSIs selected from the 2024-01-02 published generation that have events
both before 06:00 UTC and after 18:00 UTC, guaranteeing ≥ 12 h of coverage
for gap detection).  It is NOT a full-day run, a live feed or a GS-10 baseline.
"""
from __future__ import annotations

import hashlib
import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RECEIPT_PATH = ROOT / "docs" / "gs09_file_replay_seam_run.json"

# SHA-256 of the receipt file bytes — locks the committed evidence.
RECEIPT_SHA256 = "8a0813a903ba99f2507fb339a5be45a6b07e214d4d6548860e96a7d3814c8be5"


class FileReplaySeamEvidenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        text = RECEIPT_PATH.read_bytes()
        cls.sha = hashlib.sha256(text).hexdigest()
        cls.receipt = json.loads(text)

    def test_receipt_digest_unchanged(self):
        self.assertEqual(self.sha, RECEIPT_SHA256,
                         "Receipt was edited after the run; re-run the pipeline to get a new receipt "
                         "and update RECEIPT_SHA256 in this file.")

    def test_status_passed(self):
        self.assertEqual(self.receipt["status"], "passed")

    def test_all_checks_true(self):
        checks = self.receipt["checks"]
        for name, val in checks.items():
            self.assertTrue(val, f"check {name!r} is not True")

    def test_three_timing_metrics_present_and_positive(self):
        m = self.receipt["metrics"]
        for key in ("acquisition_seconds", "processing_seconds", "finalization_seconds"):
            self.assertIn(key, m, f"timing metric {key!r} missing")
            self.assertGreater(m[key], 0, f"{key} must be positive")

    def test_finalization_balance(self):
        f = self.receipt["finalization"]
        self.assertEqual(f["finalized"] + f["held"], f["closed_gaps"],
                         "finalized + held must equal closed_gaps")

    def test_finalization_metrics_present(self):
        f = self.receipt["finalization"]
        for key in ("finalized", "held", "refused", "censored", "closed_gaps", "by_coverage"):
            self.assertIn(key, f)
        self.assertIn("unknown", f["by_coverage"])

    def test_finalized_nonzero(self):
        """Real gaps were detected and finalized."""
        self.assertGreater(self.receipt["finalization"]["finalized"], 0)

    def test_no_vessel_identifiers(self):
        import re
        text = RECEIPT_PATH.read_text()
        hit = re.search(r"\b[0-9]{9}\b", text)
        self.assertIsNone(hit, f"receipt contains a 9-digit identifier")

    def test_replay_batch_parity(self):
        self.assertTrue(self.receipt["replay"]["batch_parity_matches_independent_recompute"])

    def test_no_final_or_censored_from_replay(self):
        self.assertTrue(self.receipt["checks"]["no_final_or_censored_from_replay"])


if __name__ == "__main__":
    unittest.main()
