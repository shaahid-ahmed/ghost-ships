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

    def test_reusing_immutable_state_after_restart_keeps_pending_final_and_no_duplicate_alert(self):
        state = ReplayState(SCOPE, MMSI, min_gap_seconds=3600, allowed_lateness_seconds=900)
        state, _ = step(state, [(obs(0, "first"), CLOCK)], at=CLOCK)
        state, alert = step(state, (), at=CLOCK + timedelta(minutes=61))
        state, _ = step(state, [(obs(120, "return"), CLOCK + timedelta(minutes=120))],
                        at=CLOCK + timedelta(minutes=120))
        self.assertEqual(len(state.pending), 1)
        restarted_state = replace(state)  # pure carry copy, no durable checkpoint claimed
        resumed, final = step(restarted_state, [(obs(136, "next"), CLOCK + timedelta(minutes=136))],
                              at=CLOCK + timedelta(minutes=136))
        _, replayed = step(state, [(obs(136, "next"), CLOCK + timedelta(minutes=136))],
                           at=CLOCK + timedelta(minutes=136))
        self.assertEqual(final, replayed)
        self.assertEqual(final[0].alert_id, alert[0].alert_id)
        self.assertEqual(resumed.pending, ())

    def test_closed_gap_boundaries_match_gs06_batch_oracle_on_same_eligible_receipts(self):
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
        replay_windows = {(e.window_start, e.window_end) for e in emitted if e.status == "final"}
        batch = detect([Receipt(MMSI, int(o.at.timestamp()), 40.5, -73.9)
                        for o in (start, end, later)], cfg,
                       window_start=int(BASE.timestamp()), window_end=int(later.at.timestamp()) + 1,
                       available_days={BASE.date().isoformat()}, source_snapshot=SCOPE.source_snapshot)
        batch_windows = {(datetime.fromisoformat(e["window_start"].replace("Z", "+00:00")),
                          datetime.fromisoformat(e["window_end"].replace("Z", "+00:00")))
                         for e in batch if e["status"] == "final"}
        self.assertEqual(replay_windows, batch_windows)
        self.assertEqual(len(replay_windows), 1)

    def test_exact_duplicate_is_idempotent_but_older_late_receipt_is_counted(self):
        first = obs(0, "first")
        state = ReplayState(SCOPE, MMSI, min_gap_seconds=3600, allowed_lateness_seconds=900)
        state, _ = step(state, [(first, CLOCK)], at=CLOCK)
        state, emitted = step(state, [(first, CLOCK + timedelta(minutes=1))],
                              at=CLOCK + timedelta(minutes=1))
        self.assertEqual(emitted, ())
        self.assertEqual(state.dropped_late, 0)
        state, _ = step(state, [(obs(-1, "late"), CLOCK + timedelta(minutes=2))],
                        at=CLOCK + timedelta(minutes=2))
        self.assertEqual(state.dropped_late, 1)

    def test_eviction_without_prior_timer_marks_silent_episode_censored(self):
        state = ReplayState(SCOPE, MMSI, 3600, 900)
        state, _ = step(state, [(obs(0, "first"), CLOCK)], at=CLOCK)
        state, out = censor(state, at=CLOCK + timedelta(minutes=80))
        self.assertEqual(len(out), 1)
        self.assertEqual(out[0].status, "censored")
        self.assertIsNone(out[0].event_id)
        self.assertEqual(out[0].alert_id,
                         episode_id(SCOPE, (MMSI,), (obs(0, "first"),), kind="alert"))
        self.assertIsNone(state.last)

    def test_explicit_eviction_censors_open_gap_without_canonical_event(self):
        state = ReplayState(SCOPE, MMSI, min_gap_seconds=3600, allowed_lateness_seconds=900)
        state, _ = step(state, [(obs(0, "first"), CLOCK)], at=CLOCK)
        state, provisional = step(state, (), at=CLOCK + timedelta(minutes=70))
        state, emitted = censor(state, at=CLOCK + timedelta(minutes=80))
        self.assertEqual(len(emitted), 1)
        self.assertEqual(emitted[0].status, "censored")
        self.assertEqual(emitted[0].alert_id, provisional[0].alert_id)
        self.assertIsNone(emitted[0].event_id)
        self.assertIsNone(emitted[0].window_end)
        self.assertIsNone(state.last)
        state, again = censor(state, at=CLOCK + timedelta(minutes=90))
        self.assertEqual(again, ())

    def test_processing_delay_uses_replay_arrival_not_historical_source_clock(self):
        state = ReplayState(SCOPE, MMSI, 3600, 900)
        state, _ = step(state, [(obs(0, "first"), CLOCK)], at=CLOCK)
        state, _ = step(state, [(obs(120, "return"), CLOCK + timedelta(minutes=120))],
                        at=CLOCK + timedelta(minutes=120))
        _, emitted = step(state, [(obs(136, "progress"), CLOCK + timedelta(minutes=135))],
                          at=CLOCK + timedelta(minutes=136))
        final = [e for e in emitted if e.status == "final"][0]
        self.assertEqual(final.acquisition_seconds, 120 * 60)
        self.assertEqual(final.processing_seconds, 60)
        self.assertEqual(final.finalization_seconds, 16 * 60)

    def test_return_waits_for_event_time_watermark_then_maps_alert_to_final(self):
        first, returned, later = obs(0, "first"), obs(120, "return"), obs(136, "later")
        state = ReplayState(SCOPE, MMSI, min_gap_seconds=3600, allowed_lateness_seconds=900)
        state, _ = step(state, [(first, CLOCK)], at=CLOCK)
        state, provisional = step(state, (), at=CLOCK + timedelta(minutes=61))
        state, closed = step(state, [(returned, CLOCK + timedelta(minutes=120))],
                             at=CLOCK + timedelta(minutes=120))
        self.assertEqual(closed, (), "a return is eligibility, not a finalization watermark")
        state, idle = step(state, (), at=CLOCK + timedelta(minutes=200))
        self.assertFalse(any(e.status == "final" for e in idle),
                         "idle replay time alone cannot advance event-time watermark")
        state, emitted = step(state, [(later, CLOCK + timedelta(minutes=201))],
                              at=CLOCK + timedelta(minutes=201))
        finals = [e for e in emitted if e.status == "final"]
        self.assertEqual(len(finals), 1)
        final = finals[0]
        self.assertEqual(final.alert_id, provisional[0].alert_id)
        self.assertEqual(final.event_id, episode_id(SCOPE, (MMSI,), (first,), kind="event"))
        self.assertEqual(final.window_start, first.at)
        self.assertEqual(final.window_end, returned.at)
        self.assertEqual(final.acquisition_seconds, 7200)
        self.assertEqual(final.processing_seconds, 0)
        self.assertEqual(final.finalization_seconds, 81 * 60)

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
