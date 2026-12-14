"""Regression tests for the GS-09 real-day replay runner's window validation.

seshxnk14 (#61) showed the runner reported status=passed and labelled the input
as the Jan-2 00:00-01:00 hour even when fed Feb-5 receipts. The report must
describe the input it actually processed: the runner now validates every
receipt against the claimed window and fails closed on any out-of-window row.
"""
import hashlib
import importlib.util
import json
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
import unittest

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "gs09_real_day_replay.py"
_spec = importlib.util.spec_from_file_location("gs09_real_day_replay", _SCRIPT)
assert _spec is not None and _spec.loader is not None
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)

START = datetime(2024, 1, 2, 0, 0, tzinfo=timezone.utc)
END = datetime(2024, 1, 2, 1, 0, tzinfo=timezone.utc)


def _r(mmsi, t):
    return SimpleNamespace(mmsi=mmsi, event_time_utc=t)


class WindowValidationTests(unittest.TestCase):
    def test_in_window_receipts_pass_and_return_observed_bounds(self):
        rs = [_r("367000001", datetime(2024, 1, 2, 0, 0, 5, tzinfo=timezone.utc)),
              _r("367000002", datetime(2024, 1, 2, 0, 59, 59, tzinfo=timezone.utc))]
        lo, hi = mod.check_window(rs, START, END)
        self.assertEqual(lo, rs[0].event_time_utc)
        self.assertEqual(hi, rs[1].event_time_utc)

    def test_out_of_window_receipt_fails_closed_and_names_it(self):
        # A Feb-5 receipt (the exact scenario the reviewer found) must raise, not
        # be reported as the Jan-2 hour.
        rs = [_r("367000001", datetime(2024, 1, 2, 0, 0, 5, tzinfo=timezone.utc)),
              _r("367000002", datetime(2024, 2, 5, 0, 0, 0, tzinfo=timezone.utc))]
        with self.assertRaisesRegex(ValueError, "outside the claimed window"):
            mod.check_window(rs, START, END)

    def test_end_boundary_is_exclusive(self):
        with self.assertRaisesRegex(ValueError, "outside the claimed window"):
            mod.check_window([_r("367000001", END)], START, END)

    def test_empty_and_inverted_window_fail_closed(self):
        with self.assertRaisesRegex(ValueError, "no receipts"):
            mod.check_window([], START, END)
        with self.assertRaisesRegex(ValueError, "strictly after"):
            mod.check_window([_r("367000001", START)], END, START)

    def test_window_bound_requires_utc_offset(self):
        self.assertEqual(mod._parse_instant("2024-01-02T00:00:00Z"), START)
        with self.assertRaisesRegex(ValueError, "UTC offset"):
            mod._parse_instant("2024-01-02T00:00:00")


class DeriveDayTests(unittest.TestCase):
    def test_provenance_day_follows_the_validated_window_not_a_constant(self):
        # seshxnk14 (#61): Feb-5 data with a correct Feb-5 window must report a
        # Feb-5 day/generation, never a hardcoded Jan-2.
        feb_start = datetime(2024, 2, 5, 0, 0, tzinfo=timezone.utc)
        feb_end = datetime(2024, 2, 5, 1, 0, tzinfo=timezone.utc)
        self.assertEqual(mod.derive_day(feb_start, feb_end), "2024-02-05")
        self.assertEqual(mod.derive_day(START, END), "2024-01-02")

    def test_full_day_window_is_single_day(self):
        self.assertEqual(
            mod.derive_day(START, datetime(2024, 1, 3, 0, 0, tzinfo=timezone.utc)),
            "2024-01-02")

    def test_window_spanning_two_days_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "spans more than one UTC day"):
            mod.derive_day(START, datetime(2024, 1, 3, 0, 0, 1, tzinfo=timezone.utc))


class BoundedReplayEvidenceTests(unittest.TestCase):
    """A retained Jan-2 hour was rerun locally through the real replay runner.

    This is not a fresh source download, a full day, a cluster run, or GS-06
    finalization: bind the generated identifier-free aggregate to #61's prior
    reviewed hour and to a checked-in digest, without storing private rows.
    """
    PATH = Path(__file__).resolve().parents[1] / "docs/gs09_real_day_replay_alert_ids_run.json"
    SHA256 = "c4750552782caef7d6faa36218734b198479bb6bdec92a6ba929298edaa64f7b"

    def test_generated_receipt_hash_and_reconciled_hour(self):
        self.assertTrue(self.PATH.is_file(), "generated bounded replay receipt missing")
        raw = self.PATH.read_bytes()
        self.assertEqual(hashlib.sha256(raw).hexdigest(), self.SHA256)
        new = json.loads(raw)
        old = json.loads((self.PATH.parent / "gs09_real_day_replay_run.json").read_text())
        self.assertEqual(new["status"], "passed")
        self.assertTrue(all(new["checks"].values()))
        self.assertIs(new["checks"]["batch_parity_matches_independent_recompute"], True)
        self.assertIs(new["checks"]["closed_unknown_alert_ids_present"], True)
        self.assertEqual(new["closed_unknown_alert_ids_count"], new["status_counts"]["unknown"])
        self.assertEqual(new["source"], old["source"])
        for key in ("rows_in_slice", "rows_replayed", "clean_mmsi_replayed",
                    "alerts_total", "status_counts", "same_time_conflict_rows_deferred"):
            self.assertEqual(new[key], old[key], key)
        self.assertEqual(new["rows_replayed"] + new["same_time_conflict_rows_deferred"],
                         new["rows_in_slice"])
        self.assertEqual(sum(new["status_counts"].values()), new["alerts_total"])
        self.assertEqual(new["status_counts"], {"provisional": 792, "unknown": 1647})


if __name__ == "__main__":
    unittest.main()
