"""Fixture-scale replay lifecycle; no live feed or detector parity claim."""
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
import re
import unittest

from ghost_ships.detectors.coverage_gaps import Receipt, detect

from ghost_ships.lake.event_identity import IdentityScope, Observation, episode_id
from ghost_ships.replay.state import ReplayState, censor, step

SCOPE = IdentityScope("a" * 64, "b" * 16, "gaps", "gs06-oracle-0.2")
MMSI = "367000001"
BASE = datetime(2024, 2, 5, 10, tzinfo=timezone.utc)
CLOCK = datetime(2026, 12, 12, 10, tzinfo=timezone.utc)

def obs(minutes, ref):
    return Observation(BASE + timedelta(minutes=minutes), ref)

class ReplayStateTests(unittest.TestCase):
    def test_in_watermark_older_receipt_is_rejected_without_mutating_state(self):
        state = ReplayState(SCOPE, MMSI, 3600, 900)
        state, _ = step(state, [(obs(0, "first"), CLOCK)], at=CLOCK)
        state, _ = step(state, [(obs(10, "second"), CLOCK + timedelta(minutes=10))],
                        at=CLOCK + timedelta(minutes=10))
        with self.assertRaisesRegex(ValueError, "out-of-order"):
            step(state, [(obs(5, "late"), CLOCK + timedelta(minutes=11))],
                 at=CLOCK + timedelta(minutes=11))
        self.assertEqual(state.last, obs(10, "second"))
        self.assertEqual(state.dropped_late, 0)

    def test_same_time_conflicting_evidence_is_rejected(self):
        state = ReplayState(SCOPE, MMSI, 3600, 900)
        with self.assertRaisesRegex(ValueError, "same-time conflict"):
            step(state, [(obs(0, "first"), CLOCK), (obs(0, "other"), CLOCK)], at=CLOCK)

    def test_short_source_return_retracts_provisional_without_mutating_past_alert(self):
        state = ReplayState(SCOPE, MMSI, 3600, 900)
        state, _ = step(state, [(obs(0, "first"), CLOCK)], at=CLOCK)
        state, prior = step(state, (), at=CLOCK + timedelta(minutes=61))
        state, returned = step(state, [(obs(30, "return"), CLOCK + timedelta(minutes=70))],
                               at=CLOCK + timedelta(minutes=70))
        self.assertEqual([e.status for e in returned], ["retracted"])
        self.assertEqual(returned[0].alert_id, prior[0].alert_id)
        self.assertIsNone(returned[0].event_id)
        self.assertEqual(prior[0].status, "provisional")
        self.assertIsNone(prior[0].window_end)
        self.assertEqual(state.pending, ())

    def test_closed_unknown_mints_stable_alert_id_without_prior_provisional(self):
        first = obs(0, "first")
        state = ReplayState(SCOPE, MMSI, 3600, 900)
        state, _ = step(state, [(first, CLOCK)], at=CLOCK)
        state, _ = step(state, [(obs(120, "return"), CLOCK + timedelta(minutes=120))],
                        at=CLOCK + timedelta(minutes=120))
        _, emitted = step(state, [(obs(136, "progress"), CLOCK + timedelta(minutes=136))],
                          at=CLOCK + timedelta(minutes=136))
        self.assertEqual([e.status for e in emitted], ["unknown"])
        self.assertEqual(emitted[0].alert_id,
                         episode_id(SCOPE, (MMSI,), (first,), kind="alert"))
        self.assertIsNone(emitted[0].event_id)
        self.assertIsNone(emitted[0].finalization_seconds)

    def test_closed_unknown_reuses_prior_provisional_alert_id(self):
        state = ReplayState(SCOPE, MMSI, 3600, 900)
        state, _ = step(state, [(obs(0, "first"), CLOCK)], at=CLOCK)
        state, provisional = step(state, (), at=CLOCK + timedelta(minutes=61))
        state, _ = step(state, [(obs(120, "return"), CLOCK + timedelta(minutes=120))],
                        at=CLOCK + timedelta(minutes=120))
        _, unknown = step(state, [(obs(136, "progress"), CLOCK + timedelta(minutes=136))],
                          at=CLOCK + timedelta(minutes=136))
        self.assertEqual(unknown[0].alert_id, provisional[0].alert_id)

    def test_closed_unknown_alert_id_is_invariant_to_future_receipts(self):
        first, returned, later = obs(0, "first"), obs(120, "return"), obs(136, "later")
        state = ReplayState(SCOPE, MMSI, 3600, 900)
        state, _ = step(state, [(first, CLOCK)], at=CLOCK)
        state, _ = step(state, [(returned, CLOCK + timedelta(minutes=120))],
                        at=CLOCK + timedelta(minutes=120))
        _, unknown_a = step(state, [(later, CLOCK + timedelta(minutes=136))],
                            at=CLOCK + timedelta(minutes=136))
        _, unknown_b = step(state, [(obs(180, "different-future"),
                                    CLOCK + timedelta(minutes=136))],
                            at=CLOCK + timedelta(minutes=136))
        self.assertEqual(unknown_a[0].alert_id, unknown_b[0].alert_id)
        self.assertEqual(unknown_a[0].alert_id,
                         episode_id(SCOPE, (MMSI,), (first,), kind="alert"))
        other_scope = IdentityScope("f" * 64, SCOPE.config_hash,
                                    SCOPE.detector, SCOPE.detector_version)
        other = ReplayState(other_scope, MMSI, 3600, 900)
        other, _ = step(other, [(first, CLOCK)], at=CLOCK)
        other, _ = step(other, [(returned, CLOCK + timedelta(minutes=120))],
                        at=CLOCK + timedelta(minutes=120))
        _, unknown_other = step(other, [(later, CLOCK + timedelta(minutes=136))],
                                at=CLOCK + timedelta(minutes=136))
        self.assertNotEqual(unknown_a[0].alert_id, unknown_other[0].alert_id)

    def test_unverified_closed_gap_cannot_claim_final_or_canonical_id(self):
        state = ReplayState(SCOPE, MMSI, 3600, 900)
        state, _ = step(state, [(obs(0, "first"), CLOCK)], at=CLOCK)
        state, _ = step(state, [(obs(120, "return"), CLOCK + timedelta(minutes=120))],
                        at=CLOCK + timedelta(minutes=120))
        _, emitted = step(state, [(obs(136, "progress"), CLOCK + timedelta(minutes=136))],
                          at=CLOCK + timedelta(minutes=136))
        self.assertEqual([e.status for e in emitted], ["unknown"])
        self.assertIsNone(emitted[0].event_id)
        self.assertEqual((emitted[0].window_start, emitted[0].window_end),
                         (obs(0, "first").at, obs(120, "return").at))

    def test_replay_clock_is_not_a_verified_source_window_for_censor(self):
        state = ReplayState(SCOPE, MMSI, 3600, 900)
        state, _ = step(state, [(obs(0, "first"), CLOCK)], at=CLOCK)
        with self.assertRaisesRegex(ValueError, "verified source window"):
            censor(state, at=CLOCK + timedelta(minutes=80))
        self.assertEqual(state.last, obs(0, "first"))

    def test_future_only_changes_do_not_modify_past_provisional(self):
        state = ReplayState(SCOPE, MMSI, min_gap_seconds=3600, allowed_lateness_seconds=900)
        state, _ = step(state, [(obs(0, "first"), CLOCK)], at=CLOCK)
        state, before = step(state, (), at=CLOCK + timedelta(minutes=61))
        self.assertEqual(before[0].window_end, None)
        self.assertEqual(before[0].event_id, None)
        _, future_a = step(state, [(obs(120, "return-a"), CLOCK + timedelta(minutes=120))],
                           at=CLOCK + timedelta(minutes=120))
        _, future_b = step(state, [(obs(180, "return-b"), CLOCK + timedelta(minutes=120))],
                           at=CLOCK + timedelta(minutes=120))
        self.assertEqual(future_a, future_b)
        self.assertEqual(before[0].alert_id, episode_id(SCOPE, (MMSI,), (obs(0, "first"),), kind="alert"))

    def test_reusing_immutable_state_after_restart_keeps_pending_unknown_and_no_duplicate_alert(self):
        state = ReplayState(SCOPE, MMSI, min_gap_seconds=3600, allowed_lateness_seconds=900)
        state, _ = step(state, [(obs(0, "first"), CLOCK)], at=CLOCK)
        state, alert = step(state, (), at=CLOCK + timedelta(minutes=61))
        state, _ = step(state, [(obs(120, "return"), CLOCK + timedelta(minutes=120))],
                        at=CLOCK + timedelta(minutes=120))
        self.assertEqual(len(state.pending), 1)
        restarted_state = replace(state)  # pure carry copy, no durable checkpoint claimed
        resumed, unknown = step(restarted_state, [(obs(136, "next"), CLOCK + timedelta(minutes=136))],
                              at=CLOCK + timedelta(minutes=136))
        _, replayed = step(state, [(obs(136, "next"), CLOCK + timedelta(minutes=136))],
                           at=CLOCK + timedelta(minutes=136))
        self.assertEqual(unknown, replayed)
        self.assertEqual(unknown[0].status, "unknown")
        self.assertIsNone(unknown[0].event_id)
        self.assertEqual(unknown[0].alert_id, alert[0].alert_id)
        self.assertEqual(resumed.pending, ())

    def test_closed_candidate_boundaries_match_oracle_but_not_its_status_or_identity(self):
        cfg = {}
        for line in (Path(__file__).resolve().parents[1] / "configs/config.yaml").read_text().splitlines():
            match = re.match(r"^([a-z_]+):\s*([0-9.]+)\s*(#.*)?$", line)
            if match:
                cfg[match.group(1)] = float(match.group(2)) if "." in match.group(2) else int(match.group(2))
        threshold = int(cfg["dark_gap_min_minutes"] * 60)
        start = obs(0, "first")
        end = obs(120, "return")
        later = obs(136, "later")
        state = ReplayState(SCOPE, MMSI, threshold, 900)
        state, _ = step(state, [(start, CLOCK)], at=CLOCK)
        state, _ = step(state, [(end, CLOCK + timedelta(minutes=120))], at=CLOCK + timedelta(minutes=120))
        _, emitted = step(state, [(later, CLOCK + timedelta(minutes=136))],
                          at=CLOCK + timedelta(minutes=136))
        replay_windows = {(e.window_start, e.window_end) for e in emitted if e.status == "unknown"}
        batch = detect([Receipt(MMSI, int(o.at.timestamp()), 40.5, -73.9)
                        for o in (start, end, later)], cfg,
                       window_start=int(BASE.timestamp()), window_end=int(later.at.timestamp()) + 1,
                       available_days={BASE.date().isoformat()}, source_snapshot=SCOPE.source_snapshot)
        batch_windows = {(datetime.fromisoformat(e["window_start"].replace("Z", "+00:00")),
                          datetime.fromisoformat(e["window_end"].replace("Z", "+00:00")))
                         for e in batch if e["status"] == "final"}
        self.assertEqual(replay_windows, batch_windows)
        self.assertEqual(len(replay_windows), 1)
        self.assertIsNone(emitted[0].event_id)
        self.assertIsNotNone(batch[0]["event_id"])
        self.assertNotEqual(episode_id(SCOPE, (MMSI,), (start,), kind="event"),
                            batch[0]["event_id"])

    def test_exact_duplicate_is_idempotent_but_older_late_receipt_is_rejected(self):
        first = obs(0, "first")
        state = ReplayState(SCOPE, MMSI, min_gap_seconds=3600, allowed_lateness_seconds=900)
        state, _ = step(state, [(first, CLOCK)], at=CLOCK)
        state, emitted = step(state, [(first, CLOCK + timedelta(minutes=1))],
                              at=CLOCK + timedelta(minutes=1))
        self.assertEqual(emitted, ())
        self.assertEqual(state.dropped_late, 0)
        with self.assertRaisesRegex(ValueError, "out-of-order"):
            step(state, [(obs(-1, "late"), CLOCK + timedelta(minutes=2))],
                 at=CLOCK + timedelta(minutes=2))
        self.assertEqual(state.dropped_late, 0)

    def test_eviction_without_prior_timer_cannot_invent_source_window(self):
        state = ReplayState(SCOPE, MMSI, 3600, 900)
        state, _ = step(state, [(obs(0, "first"), CLOCK)], at=CLOCK)
        with self.assertRaisesRegex(ValueError, "verified source window"):
            censor(state, at=CLOCK + timedelta(minutes=80))
        self.assertEqual(state.last, obs(0, "first"))

    def test_eviction_after_provisional_cannot_silently_discard_open_gap(self):
        state = ReplayState(SCOPE, MMSI, min_gap_seconds=3600, allowed_lateness_seconds=900)
        state, _ = step(state, [(obs(0, "first"), CLOCK)], at=CLOCK)
        state, provisional = step(state, (), at=CLOCK + timedelta(minutes=70))
        with self.assertRaisesRegex(ValueError, "verified source window"):
            censor(state, at=CLOCK + timedelta(minutes=80))
        self.assertTrue(state.alerted)
        self.assertEqual(state.last, obs(0, "first"))
        self.assertEqual(provisional[0].status, "provisional")
        self.assertIsNone(provisional[0].window_end)

    def test_processing_delay_uses_replay_arrival_not_historical_source_clock(self):
        state = ReplayState(SCOPE, MMSI, 3600, 900)
        state, _ = step(state, [(obs(0, "first"), CLOCK)], at=CLOCK)
        state, _ = step(state, [(obs(120, "return"), CLOCK + timedelta(minutes=120))],
                        at=CLOCK + timedelta(minutes=120))
        _, emitted = step(state, [(obs(136, "progress"), CLOCK + timedelta(minutes=135))],
                          at=CLOCK + timedelta(minutes=136))
        candidate = [e for e in emitted if e.status == "unknown"][0]
        self.assertEqual(candidate.acquisition_seconds, 120 * 60)
        self.assertEqual(candidate.processing_seconds, 60)
        self.assertIsNone(candidate.finalization_seconds, "unknown is not a finalization")

    def test_return_waits_for_event_time_watermark_then_marks_unverified_candidate_unknown(self):
        first, returned, later = obs(0, "first"), obs(120, "return"), obs(136, "later")
        state = ReplayState(SCOPE, MMSI, min_gap_seconds=3600, allowed_lateness_seconds=900)
        state, _ = step(state, [(first, CLOCK)], at=CLOCK)
        state, provisional = step(state, (), at=CLOCK + timedelta(minutes=61))
        state, closed = step(state, [(returned, CLOCK + timedelta(minutes=120))],
                             at=CLOCK + timedelta(minutes=120))
        self.assertEqual(closed, (), "a return is eligibility, not a finalization watermark")
        state, idle = step(state, (), at=CLOCK + timedelta(minutes=200))
        self.assertFalse(any(e.status == "unknown" for e in idle),
                         "idle replay time alone cannot advance event-time watermark")
        state, emitted = step(state, [(later, CLOCK + timedelta(minutes=201))],
                              at=CLOCK + timedelta(minutes=201))
        unknowns = [e for e in emitted if e.status == "unknown"]
        self.assertEqual(len(unknowns), 1)
        candidate = unknowns[0]
        self.assertEqual(candidate.alert_id, provisional[0].alert_id)
        self.assertIsNone(candidate.event_id)
        self.assertEqual(candidate.window_start, first.at)
        self.assertEqual(candidate.window_end, returned.at)
        self.assertEqual(candidate.acquisition_seconds, 7200)
        self.assertEqual(candidate.processing_seconds, 0)
        self.assertIsNone(candidate.finalization_seconds, "unknown is not a finalization")

    def test_timer_emits_provisional_only_after_strict_gap_threshold(self):
        first = obs(0, "first")
        state = ReplayState(SCOPE, MMSI, min_gap_seconds=3600, allowed_lateness_seconds=900)
        state, emitted = step(state, [(first, CLOCK)], at=CLOCK)
        self.assertEqual(emitted, ())
        state, emitted = step(state, (), at=CLOCK + timedelta(minutes=60))
        self.assertEqual(emitted, ())
        state, emitted = step(state, (), at=CLOCK + timedelta(minutes=61))
        self.assertEqual(len(emitted), 1)
        self.assertEqual(emitted[0].status, "provisional")
        self.assertEqual(emitted[0].alert_id, episode_id(SCOPE, (MMSI,), (first,), kind="alert"))
        self.assertIsNone(emitted[0].event_id)
        self.assertEqual(emitted[0].acquisition_seconds, 3660)
        self.assertEqual(emitted[0].processing_seconds, 0)
        self.assertEqual(emitted[0].at, CLOCK + timedelta(minutes=61))
        state, emitted = step(state, (), at=CLOCK + timedelta(minutes=62))
        self.assertEqual(emitted, ())

if __name__ == "__main__":
    unittest.main()
