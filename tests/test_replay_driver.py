"""GS-09 file-source replay driver, source-window verification and checkpoint.

These tests build small, deterministic persisted silver `heard_at` days (the
frozen 15-column GS-05 contract) and drive the pure single-MMSI replay state
from them. They assert window-length invariance (mirroring the GS-06
chunk-parity property), snapshot binding, and durable checkpoint/restore. No
GS-06 coverage/finalization logic is exercised: every emitted transition is
provisional/unknown and labelled ``pending_gs06``.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import unittest

try:
    import pyarrow  # noqa: F401
    import pyarrow.parquet  # noqa: F401
    _HAVE_PYARROW = True
except ImportError:  # pragma: no cover - optional local profile
    _HAVE_PYARROW = False

from ghost_ships.lake.event_identity import IdentityScope, Observation, episode_id
from ghost_ships.replay import driver as drv

SNAP = "a" * 64
CHASH = "b" * 16
MMSI_A = "367000001"
MMSI_B = "367000002"
DAY = "2024-02-05"
BASE = datetime(2024, 2, 5, 0, 0, tzinfo=timezone.utc)
CLOCK = datetime(2026, 12, 12, 10, 0, tzinfo=timezone.utc)


def _rows(spec, *, snapshot=SNAP):
    """spec: list of (mmsi, minute, row_ordinal). Builds frozen 15-col dict rows."""
    out = []
    for mmsi, minute, ordinal in spec:
        t = BASE + timedelta(minutes=minute)
        out.append({
            "date": DAY, "source_date": DAY,
            "source_file": f"ais-{DAY}.csv.zst",
            "source_sha256": "c" * 64, "source_row_key": f"{snapshot[:8]}:{ordinal}",
            "source_snapshot": snapshot, "schema_version": "silver-1",
            "mmsi": mmsi, "event_time_utc": t,
            "longitude": -73.9, "latitude": 40.5, "has_valid_position": True,
            "qc_flags": [], "same_time_conflict": False, "duplicate_multiplicity": 1,
        })
    return out


def _write_day(path, rows):
    import pyarrow as pa
    import pyarrow.parquet as pq
    table = pa.Table.from_pylist(rows, schema=drv.HEARD_AT_ARROW_SCHEMA)
    pq.write_table(table, str(Path(path) / "part-0.parquet"))


@unittest.skipUnless(_HAVE_PYARROW, "optional local PyArrow profile is unavailable")
class SourceVerificationTests(unittest.TestCase):
    def test_reads_persisted_day_and_binds_single_source_snapshot(self):
        with tempfile.TemporaryDirectory(dir=".") as d:
            _write_day(d, _rows([(MMSI_A, 0, 0), (MMSI_A, 200, 1), (MMSI_B, 5, 2)]))
            verified, receipts = drv.read_heard_at_day(d, config_hash=CHASH)
        self.assertEqual(verified.source_snapshot, SNAP)
        self.assertEqual(verified.scope.source_snapshot, SNAP)
        self.assertEqual(len(receipts), 3)
        # Deterministic order: by (mmsi, event_time, source_row_key).
        self.assertEqual([r.mmsi for r in receipts], [MMSI_A, MMSI_A, MMSI_B])

    def test_mixed_source_snapshots_in_one_day_are_rejected(self):
        with tempfile.TemporaryDirectory(dir=".") as d:
            rows = _rows([(MMSI_A, 0, 0)]) + _rows([(MMSI_A, 10, 1)], snapshot="d" * 64)
            _write_day(d, rows)
            with self.assertRaisesRegex(ValueError, "mixed source snapshot"):
                drv.read_heard_at_day(d, config_hash=CHASH)

    def test_reads_real_gs05_style_naive_nanosecond_timestamps(self):
        # GS-05 writes event_time_utc via Spark under a UTC session; by default it
        # lands as timestamp[ns], tz-naive (INT96). The reader must accept that real
        # encoding, not only tz-aware microsecond fixtures.
        import pyarrow as pa
        import pyarrow.parquet as pq
        rows = _rows([(MMSI_A, 0, 0), (MMSI_A, 200, 1), (MMSI_B, 5, 2)])
        fields = [f if f.name != "event_time_utc"
                  else pa.field("event_time_utc", pa.timestamp("ns"))  # tz=None, ns
                  for f in drv.HEARD_AT_ARROW_SCHEMA]
        schema = pa.schema(fields)
        with tempfile.TemporaryDirectory(dir=".") as d:
            table = pa.Table.from_pylist(rows, schema=schema)
            self.assertIsNone(table.schema.field("event_time_utc").type.tz)
            pq.write_table(table, str(Path(d) / "part-0.parquet"))
            verified, receipts = drv.read_heard_at_day(d, config_hash=CHASH,
                                                       expected_snapshot=SNAP)
        self.assertEqual(len(receipts), 3)
        self.assertTrue(all(r.event_time_utc.tzinfo == timezone.utc for r in receipts))

    def test_non_timestamp_event_time_is_still_rejected(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        rows = _rows([(MMSI_A, 0, 0)])
        for r in rows:
            r["event_time_utc"] = "2024-02-05T00:00:00Z"  # string, not a timestamp
        fields = [f if f.name != "event_time_utc"
                  else pa.field("event_time_utc", pa.string())
                  for f in drv.HEARD_AT_ARROW_SCHEMA]
        with tempfile.TemporaryDirectory(dir=".") as d:
            pq.write_table(pa.Table.from_pylist(rows, schema=pa.schema(fields)),
                           str(Path(d) / "part-0.parquet"))
            with self.assertRaisesRegex(ValueError, "event_time_utc"):
                drv.read_heard_at_day(d, config_hash=CHASH)

    def test_declared_expected_snapshot_mismatch_is_rejected(self):
        with tempfile.TemporaryDirectory(dir=".") as d:
            _write_day(d, _rows([(MMSI_A, 0, 0)]))
            with self.assertRaisesRegex(ValueError, "expected source snapshot"):
                drv.read_heard_at_day(d, config_hash=CHASH, expected_snapshot="e" * 64)

    def test_wrong_schema_day_is_rejected(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        with tempfile.TemporaryDirectory(dir=".") as d:
            bad = pa.table({"mmsi": ["367000001"], "event_time_utc": [BASE]})
            pq.write_table(bad, str(Path(d) / "part-0.parquet"))
            with self.assertRaisesRegex(ValueError, "frozen .*heard_at"):
                drv.read_heard_at_day(d, config_hash=CHASH)

    def test_end_to_end_persisted_day_replays_pending_gs06_window_invariant(self):
        spec = [(MMSI_A, 0, 0), (MMSI_A, 200, 1), (MMSI_A, 210, 2), (MMSI_A, 400, 3),
                (MMSI_B, 5, 4)]
        with tempfile.TemporaryDirectory(dir=".") as d:
            _write_day(d, _rows(spec))
            verified, receipts = drv.read_heard_at_day(d, config_hash=CHASH,
                                                       detector="gaps",
                                                       detector_version="gs06-oracle-0.2")
            whole = drv.replay_day(verified, receipts, min_gap_seconds=3600,
                                   allowed_lateness_seconds=900, base_clock=CLOCK,
                                   window_seconds=10 ** 9)
            fine = drv.replay_day(verified, receipts, min_gap_seconds=3600,
                                  allowed_lateness_seconds=900, base_clock=CLOCK,
                                  window_seconds=60)
        self.assertEqual(whole.alerts, fine.alerts)
        statuses = {a.status for a in whole.alerts}
        self.assertTrue(statuses <= {"provisional", "unknown", "retracted"})
        self.assertTrue(all(a.pending_gs06 and a.coverage_status == "pending_gs06"
                            and a.canonical_event_id is None for a in whole.alerts))
        self.assertEqual({a.source_snapshot for a in whole.alerts}, {SNAP})


def _receipts(spec, *, snapshot=SNAP):
    """spec: (mmsi, minute, ordinal) -> tuple[drv.Receipt], source-sorted."""
    out = [drv.Receipt(mmsi, BASE + timedelta(minutes=m), f"{snapshot[:8]}:{o}", snapshot)
           for mmsi, m, o in spec]
    out.sort(key=lambda r: (r.mmsi, r.event_time_utc, r.source_row_key))
    return tuple(out)


def _verified(snapshot=SNAP):
    return drv.VerifiedSource(snapshot, IdentityScope(snapshot, CHASH, "gaps", "gs06-oracle-0.2"))


# A: heard at 0, then silent 200 min (closed gap, confirmed by later receipts), then 210, 400.
# B: heard once at minute 5, then silent to the window's data end (open trailing candidate).
SCENARIO = [(MMSI_A, 0, 0), (MMSI_A, 200, 1), (MMSI_A, 210, 2), (MMSI_A, 400, 3),
            (MMSI_B, 5, 4)]


class ReplayEngineTests(unittest.TestCase):
    def _run(self, window_seconds):
        return drv.replay_day(_verified(), _receipts(SCENARIO), min_gap_seconds=3600,
                              allowed_lateness_seconds=900, base_clock=CLOCK,
                              window_seconds=window_seconds)

    def test_window_length_does_not_change_alerts_or_final_state(self):
        whole = self._run(10 ** 9)
        fine = self._run(60)
        medium = self._run(3600)
        self.assertEqual(whole.alerts, fine.alerts)
        self.assertEqual(whole.alerts, medium.alerts)
        self.assertEqual(whole.checkpoint.states, fine.checkpoint.states)
        self.assertEqual(whole.checkpoint.states, medium.checkpoint.states)

    def test_closed_gap_is_unknown_pending_gs06_never_final(self):
        result = self._run(3600)
        a_unknown = [a for a in result.alerts if a.mmsi == MMSI_A and a.status == "unknown"]
        self.assertEqual(len(a_unknown), 1)
        alert = a_unknown[0]
        self.assertEqual(alert.window_start, BASE)
        self.assertEqual(alert.window_end, BASE + timedelta(minutes=200))
        expected_alert = episode_id(_verified().scope, (MMSI_A,),
                                    (Observation(BASE, f"{SNAP[:8]}:0"),), kind="alert")
        self.assertEqual(alert.alert_id, expected_alert)
        self.assertTrue(alert.pending_gs06)
        self.assertEqual(alert.coverage_status, "pending_gs06")
        self.assertIsNone(alert.canonical_event_id)
        self.assertIsNone(alert.event_id)
        self.assertEqual(alert.source_snapshot, SNAP)
        self.assertNotIn("final", {a.status for a in result.alerts})
        self.assertNotIn("censored", {a.status for a in result.alerts})

    def test_trailing_silence_is_open_provisional_bound_to_scope(self):
        result = self._run(3600)
        b = [a for a in result.alerts if a.mmsi == MMSI_B]
        self.assertEqual([a.status for a in b], ["provisional"])
        self.assertEqual(b[0].window_start, BASE + timedelta(minutes=5))
        self.assertIsNone(b[0].window_end)
        expected_id = episode_id(_verified().scope, (MMSI_B,),
                                 (Observation(BASE + timedelta(minutes=5), f"{SNAP[:8]}:4"),),
                                 kind="alert")
        self.assertEqual(b[0].alert_id, expected_id)
        self.assertTrue(b[0].pending_gs06)

    def test_a_different_snapshot_never_reuses_an_alert_id(self):
        base_result = self._run(3600)
        other = drv.replay_day(_verified("f" * 64), _receipts(SCENARIO, snapshot="f" * 64),
                               min_gap_seconds=3600, allowed_lateness_seconds=900,
                               base_clock=CLOCK, window_seconds=3600)
        base_ids = {a.alert_id for a in base_result.alerts if a.alert_id}
        other_ids = {a.alert_id for a in other.alerts if a.alert_id}
        self.assertTrue(base_ids)
        self.assertEqual(base_ids & other_ids, set())

    def test_replay_rejects_receipts_attributed_to_another_snapshot(self):
        with self.assertRaisesRegex(ValueError, "snapshot"):
            drv.replay_day(_verified("f" * 64), _receipts(SCENARIO),
                           min_gap_seconds=3600, allowed_lateness_seconds=900,
                           base_clock=CLOCK, window_seconds=3600)

    def test_same_time_conflicting_receipts_fail_closed(self):
        rows = _receipts([(MMSI_A, 0, 0), (MMSI_A, 0, 1)])  # same instant, distinct keys
        with self.assertRaisesRegex(ValueError, "same-time conflict"):
            drv.replay_day(_verified(), rows, min_gap_seconds=3600,
                           allowed_lateness_seconds=900, base_clock=CLOCK, window_seconds=3600)


class BatchParityTests(unittest.TestCase):
    """Exact eligible-batch parity: the stateful, windowed replay engine must
    emit exactly what an independent declarative recomputation derives from the
    per-MMSI event sequence, for every window length."""

    def _replay(self, receipts, *, window_seconds, verified=None, min_gap=3600, lateness=900):
        return drv.replay_day(verified or _verified(), receipts, min_gap_seconds=min_gap,
                              allowed_lateness_seconds=lateness, base_clock=CLOCK,
                              window_seconds=window_seconds)

    def test_scenario_replay_matches_independent_batch_for_every_window(self):
        receipts = _receipts(SCENARIO)
        batch = drv.batch_alerts(_verified(), receipts, min_gap_seconds=3600,
                                 allowed_lateness_seconds=900)
        # Non-trivial: the eligible batch does produce alerts to agree on.
        self.assertTrue(batch)
        for window_seconds in (60, 3600, 10 ** 9):
            result = self._replay(receipts, window_seconds=window_seconds)
            self.assertEqual(drv.replay_parity_keys(result), batch,
                             f"batch parity broke at window_seconds={window_seconds}")

    def test_closed_unknown_batch_alert_uses_gap_start_observation_and_scope(self):
        receipts = _receipts(SCENARIO)
        unknown = [r for r in drv.batch_alerts(_verified(), receipts,
                    min_gap_seconds=3600, allowed_lateness_seconds=900) if r[1] == "unknown"]
        self.assertEqual(len(unknown), 1)
        expected = episode_id(_verified().scope, (MMSI_A,),
                              (Observation(BASE, f"{SNAP[:8]}:0"),), kind="alert")
        self.assertEqual(unknown[0][2], expected)
        other = drv.batch_alerts(_verified("f" * 64), _receipts(SCENARIO, snapshot="f" * 64),
                                 min_gap_seconds=3600, allowed_lateness_seconds=900)
        self.assertNotEqual(unknown[0][2], next(r[2] for r in other if r[1] == "unknown"))

    def test_multi_vessel_mixed_gaps_returns_and_trailing_match_batch(self):
        C, D, E = "367000003", "367000004", "367000005"
        spec = [
            (C, 0, 0), (C, 100, 1), (C, 110, 2), (C, 300, 3), (C, 305, 4),  # one released gap + one unreleased
            (D, 50, 5), (D, 500, 6),       # long gap ending before its last? last=500, gap ends at last -> no unknown
            (E, 0, 7), (E, 1000, 8),       # holds global max; gap ends at last -> nothing
        ]
        receipts = _receipts(spec)
        batch = drv.batch_alerts(_verified(), receipts, min_gap_seconds=3600,
                                 allowed_lateness_seconds=900)
        result = self._replay(receipts, window_seconds=60)
        self.assertEqual(drv.replay_parity_keys(result), batch)
        self.assertEqual(drv.replay_parity_keys(self._replay(receipts, window_seconds=10 ** 9)),
                         batch)
        statuses = sorted(s for _, s, *_ in batch)
        # C: unknown(0,100) + trailing provisional(305); D: trailing provisional(500); E: nothing.
        self.assertEqual(statuses, ["provisional", "provisional", "unknown"])

    def test_release_watermark_boundary_is_exact(self):
        # gap (0, 70min) = 4200s > min_gap; a later same-MMSI event at 85min sets
        # the per-MMSI watermark. The closed gap is released as unknown iff the
        # watermark has advanced >= lateness past the gap end (85-70 == 15min).
        receipts = _receipts([(MMSI_A, 0, 0), (MMSI_A, 70, 1), (MMSI_A, 85, 2)])
        at_boundary = drv.batch_alerts(_verified(), receipts, min_gap_seconds=3600,
                                       allowed_lateness_seconds=900)
        self.assertEqual([s for _, s, *_ in at_boundary], ["unknown"])
        self.assertEqual(drv.replay_parity_keys(
            self._replay(receipts, window_seconds=60, lateness=900)), at_boundary)
        just_over = drv.batch_alerts(_verified(), receipts, min_gap_seconds=3600,
                                     allowed_lateness_seconds=901)
        self.assertEqual(just_over, [], "a watermark one second short must not release the gap")
        self.assertEqual(drv.replay_parity_keys(
            self._replay(receipts, window_seconds=60, lateness=901)), just_over)

    def test_zero_lateness_releases_closed_gap_at_its_last_event(self):
        receipts = _receipts([(MMSI_A, 0, 0), (MMSI_A, 70, 1)])
        expected = drv.batch_alerts(_verified(), receipts, min_gap_seconds=3600,
                                     allowed_lateness_seconds=0)
        actual = self._replay(receipts, window_seconds=60, lateness=0)
        self.assertEqual([r[1] for r in expected], ["unknown"])
        self.assertEqual(drv.replay_parity_keys(actual), expected)

    def test_parity_equality_is_load_bearing_not_vacuous(self):
        # Dropping a genuinely eligible vessel from the batch MUST break parity,
        # proving the equality is not trivially true on empty/partial sets.
        receipts = _receipts(SCENARIO)
        full = self._replay(receipts, window_seconds=60)
        without_b = tuple(r for r in receipts if r.mmsi != MMSI_B)
        partial = drv.batch_alerts(_verified(), without_b, min_gap_seconds=3600,
                                   allowed_lateness_seconds=900)
        self.assertNotEqual(drv.replay_parity_keys(full), partial)

    def test_batch_and_engine_agree_on_empty_day(self):
        self.assertEqual(drv.batch_alerts(_verified(), (), min_gap_seconds=3600,
                                          allowed_lateness_seconds=900), [])
        result = self._replay((), window_seconds=60)
        self.assertEqual(drv.replay_parity_keys(result), [])

    def test_batch_fails_closed_on_same_time_conflict_like_the_engine(self):
        rows = _receipts([(MMSI_A, 0, 0), (MMSI_A, 0, 1)])  # same instant, distinct keys
        with self.assertRaisesRegex(ValueError, "same-time conflict"):
            drv.batch_alerts(_verified(), rows, min_gap_seconds=3600, allowed_lateness_seconds=900)
        with self.assertRaisesRegex(ValueError, "same-time conflict"):
            self._replay(rows, window_seconds=3600)

    def test_batch_rejects_receipts_from_a_foreign_snapshot(self):
        with self.assertRaisesRegex(ValueError, "snapshot"):
            drv.batch_alerts(_verified("f" * 64), _receipts(SCENARIO),
                             min_gap_seconds=3600, allowed_lateness_seconds=900)


class CheckpointTests(unittest.TestCase):
    def _plan_and_cp(self):
        receipts = _receipts(SCENARIO)
        windows, min_e, flush_at = drv.plan_windows(receipts, CLOCK, 3600)
        cp0 = drv.initial_checkpoint(_verified(), min_gap_seconds=3600,
                                     allowed_lateness_seconds=900, base_clock=CLOCK,
                                     window_seconds=3600, min_event=min_e, flush_at=flush_at)
        return receipts, windows, cp0

    def test_resume_reproduces_full_run_without_re_emitting_past_alerts(self):
        full = drv.replay_day(_verified(), _receipts(SCENARIO), min_gap_seconds=3600,
                              allowed_lateness_seconds=900, base_clock=CLOCK, window_seconds=3600)
        _, windows, cp0 = self._plan_and_cp()
        self.assertGreaterEqual(len(windows), 2)
        part1, cp1 = drv.advance(_verified(), windows, cp0, count=1)
        with tempfile.TemporaryDirectory(dir=".") as d:
            path = Path(d) / "ckpt.json"
            drv.save_checkpoint(path, cp1)
            restored = drv.load_checkpoint(path)
        # Restore must reproduce identical state, not a rebuilt approximation.
        self.assertEqual(restored, cp1)
        part2, cp2 = drv.advance(_verified(), windows, restored, flush=True)
        self.assertEqual(sorted(part1 + part2, key=drv._alert_key), list(full.alerts))
        self.assertEqual(cp2.states, full.checkpoint.states)
        fp1 = {drv._fingerprint(a) for a in part1}
        fp2 = {drv._fingerprint(a) for a in part2}
        self.assertEqual(fp1 & fp2, set(), "resume must not re-emit a past alert")

    def test_resume_rejects_configuration_scope_change(self):
        _, windows, cp0 = self._plan_and_cp()
        _, cp1 = drv.advance(_verified(), windows, cp0, count=1)
        with tempfile.TemporaryDirectory(dir=".") as d:
            path = Path(d) / "ckpt.json"
            drv.save_checkpoint(path, cp1)
            restored = drv.load_checkpoint(path)
        changed = drv.VerifiedSource(SNAP, IdentityScope(SNAP, "d" * 16, "gaps", "gs06-oracle-0.2"))
        with self.assertRaisesRegex(ValueError, "config|scope"):
            drv.advance(changed, windows, restored, flush=True)

    def test_checkpoint_json_roundtrip_is_byte_stable(self):
        _, windows, cp0 = self._plan_and_cp()
        _, cp1 = drv.advance(_verified(), windows, cp0, count=4)
        with tempfile.TemporaryDirectory(dir=".") as d:
            p1, p2 = Path(d) / "a.json", Path(d) / "b.json"
            drv.save_checkpoint(p1, cp1)
            drv.save_checkpoint(p2, drv.load_checkpoint(p1))
            self.assertEqual(p1.read_bytes(), p2.read_bytes())

    def test_resume_keeps_an_already_emitted_alert_immutable(self):
        # Positive: the resumed provisional has the SAME identity as the
        # uninterrupted run (resume does not mutate a determined alert).
        full = drv.replay_day(_verified(), _receipts(SCENARIO), min_gap_seconds=3600,
                              allowed_lateness_seconds=900, base_clock=CLOCK, window_seconds=3600)
        full_prov = [a for a in full.alerts if a.status == "provisional"]
        _, windows, cp0 = self._plan_and_cp()
        part1, cp1 = drv.advance(_verified(), windows, cp0, count=2)
        part2, _ = drv.advance(_verified(), windows, cp1, flush=True)
        resumed_prov = [a for a in part2 if a.status == "provisional"]
        self.assertEqual(resumed_prov, full_prov)
        # Guard: a checkpoint that already records an alert's fingerprint must
        # refuse to emit it again (no re-emission of a past alert).
        fp = drv._fingerprint(full_prov[0])
        poisoned = replace_next(cp0, 0)
        from dataclasses import replace as _r
        poisoned = _r(poisoned, emitted=(fp,))
        with self.assertRaisesRegex(AssertionError, "re-emit"):
            drv.advance(_verified(), windows, poisoned, flush=True)


def replace_next(cp, next_window):
    from dataclasses import replace as _r
    return _r(cp, next_window=next_window)


if __name__ == "__main__":
    unittest.main()
