#!/usr/bin/env python3
"""GS-09: run the file-source replay driver on a REAL bounded Jan-2 heard_at slice.

Bounded by design: the pure per-MMSI replay materializes rows in memory, so this
replays one real event-time window (e.g. the first hour of a published, reviewed
silver ``heard_at`` generation), not a whole multi-million-row day. It
exercises the Lane-S pieces on real rows — schema validation, single-snapshot
source binding, window-length invariance, and durable checkpoint/restore — and
asserts the honesty boundary (no ``final``/``censored``/canonical id; GS-06 owns
classification). It is NOT a Q1 baseline, a full-day run, or a live feed.

Usage:
  python scripts/gs09_real_day_replay.py --slice <heard_at.parquet> \
      --expected-snapshot <64-hex> --out docs/gs09_real_day_replay_run.json \
      --window-start 2024-01-02T00:00:00Z --window-end 2024-01-02T01:00:00Z
"""
from __future__ import annotations

import argparse
import hashlib
import json
import statistics
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from ghost_ships.replay import driver as drv

BASE_CLOCK = datetime(2026, 12, 12, 0, 0, tzinfo=timezone.utc)
ALLOWED_STATUS = {"provisional", "unknown", "retracted"}


def config_hash(min_gap_seconds: int, allowed_lateness_seconds: int) -> str:
    """Deterministic 16-hex config id from the actual replay parameters."""
    blob = json.dumps({"min_gap_seconds": min_gap_seconds,
                       "allowed_lateness_seconds": allowed_lateness_seconds},
                      sort_keys=True).encode()
    return hashlib.sha256(blob).hexdigest()[:16]


def status_counts(alerts) -> dict:
    out: dict[str, int] = {}
    for a in alerts:
        out[a.status] = out.get(a.status, 0) + 1
    return out


def _parse_instant(value: str) -> datetime:
    """Parse an ISO-8601 UTC instant; require an explicit UTC designator."""
    t = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if t.tzinfo is None:
        raise ValueError(f"window bound {value!r} must carry a UTC offset (e.g. ...Z)")
    return t.astimezone(timezone.utc)


def derive_day(start: datetime, end: datetime) -> str:
    """Return the single UTC calendar day the validated window covers.

    The provenance labels (day, generation, description) must come from the
    validated input, not a hardcoded constant. Refuse a window that spans more
    than one UTC day, so the day label is unambiguous: feeding February-5 data
    with a February-5 window yields a February-5 report, never a Jan-2 one.
    """
    day = start.date()
    last = (end - timedelta(microseconds=1)).date()
    if day != last:
        raise ValueError(
            f"window [{start.isoformat()}, {end.isoformat()}) spans more than one UTC "
            f"day ({day}..{last}); run one day at a time so provenance is unambiguous")
    return day.isoformat()


def check_window(receipts, start: datetime, end: datetime):
    """Fail closed unless every receipt's event time lies in [start, end).

    Returns (min_event, max_event). Raises ValueError naming the first receipt
    outside the claimed window, so the report can never mislabel the input it
    actually processed (e.g. Feb-5 receipts reported as the Jan-2 hour).
    """
    if end <= start:
        raise ValueError("window end must be strictly after window start")
    if not receipts:
        raise ValueError("no receipts to validate against the claimed window")
    lo = hi = receipts[0].event_time_utc
    for r in receipts:
        t = r.event_time_utc
        if not (start <= t < end):
            raise ValueError(
                f"receipt (mmsi={r.mmsi}, event_time_utc={t.isoformat()}) is outside the "
                f"claimed window [{start.isoformat()}, {end.isoformat()}); the slice does not "
                "match the declared time window")
        lo = min(lo, t)
        hi = max(hi, t)
    return lo, hi


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--slice", required=True)
    ap.add_argument("--expected-snapshot", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--window-start", required=True,
                    help="claimed slice window start, ISO-8601 UTC (inclusive); validated against the data")
    ap.add_argument("--window-end", required=True,
                    help="claimed slice window end, ISO-8601 UTC (exclusive); validated against the data")
    ap.add_argument("--min-gap-seconds", type=int, default=600,
                    help="replay silence threshold (replay cadence, NOT the GS-06 coverage threshold)")
    ap.add_argument("--allowed-lateness-seconds", type=int, default=300)
    ap.add_argument("--generation", default=None,
                    help="silver generation label; default derived from the validated window day (silver-YYYY-MM-DD)")
    args = ap.parse_args()
    min_gap_seconds = args.min_gap_seconds
    allowed_lateness_seconds = args.allowed_lateness_seconds
    chash = config_hash(min_gap_seconds, allowed_lateness_seconds)

    t0 = time.monotonic()
    verified, receipts = drv.read_heard_at_day(
        args.slice, config_hash=chash, expected_snapshot=args.expected_snapshot)
    read_s = time.monotonic() - t0

    distinct_mmsi = len({r.mmsi for r in receipts})
    snapshots = {r.source_snapshot for r in receipts}
    assert snapshots == {args.expected_snapshot}, "slice is not a single expected snapshot"

    # Fail closed unless the data actually lies in the claimed window, BEFORE any
    # report is produced — the report must describe the input it really processed.
    window_start = _parse_instant(args.window_start)
    window_end = _parse_instant(args.window_end)
    observed_min, observed_max = check_window(receipts, window_start, window_end)
    # Provenance labels come from the validated window, never a hardcoded day.
    day = derive_day(window_start, window_end)
    generation = args.generation or f"silver-{day}"

    # Real AIS contains same-event-time receipts for a vessel (GS-05 flags these as
    # same_time_conflict / duplicate_multiplicity). The single-MMSI replay state
    # fails closed on them rather than fabricate an order, so partition MMSIs into
    # clean vs conflicting and replay only the clean set. Conflicting MMSIs are
    # COUNTED and reported (evidence is set aside wholesale, never silently dropped
    # row-by-row); resolving them needs a conflict policy and is deferred.
    by_mmsi: dict[str, list] = {}
    for r in receipts:
        by_mmsi.setdefault(r.mmsi, []).append(r)
    conflict_mmsi, conflict_rows = [], 0
    clean_receipts = []
    for mmsi, rs in by_mmsi.items():
        times = [r.event_time_utc for r in rs]
        if len(set(times)) != len(times):
            conflict_mmsi.append(mmsi)
            conflict_rows += len(rs)
        else:
            clean_receipts.extend(rs)
    clean_receipts = tuple(sorted(clean_receipts, key=lambda r: (r.mmsi, r.event_time_utc, r.source_row_key)))
    clean_mmsi = distinct_mmsi - len(conflict_mmsi)

    # 1) window-length invariance on real rows: a fine (60s) and a single-window
    #    (10^9 s) replay must yield identical ordered alerts and final states.
    t1 = time.monotonic()
    fine = drv.replay_day(verified, clean_receipts, min_gap_seconds=min_gap_seconds,
                          allowed_lateness_seconds=allowed_lateness_seconds,
                          base_clock=BASE_CLOCK, window_seconds=60)
    coarse = drv.replay_day(verified, clean_receipts, min_gap_seconds=min_gap_seconds,
                            allowed_lateness_seconds=allowed_lateness_seconds,
                            base_clock=BASE_CLOCK, window_seconds=10 ** 9)
    replay_s = time.monotonic() - t1
    window_invariant = (fine.alerts == coarse.alerts
                        and fine.checkpoint.states == coarse.checkpoint.states)

    # Exact eligible-batch parity on the REAL slice (AleenaBoscoK, #71 review): an
    # independent declarative recompute of the alert set must equal the engine's,
    # which is stronger evidence than the synthetic scenarios alone.
    batch = drv.batch_alerts(verified, clean_receipts, min_gap_seconds=min_gap_seconds,
                             allowed_lateness_seconds=allowed_lateness_seconds)
    batch_parity = (drv.replay_parity_keys(fine) == batch)
    unknown_ids = [a.alert_id for a in fine.alerts if a.status == "unknown"]
    unknown_ids_valid = (all(isinstance(x, str) and len(x) == 64 and
                             all(c in "0123456789abcdef" for c in x) for x in unknown_ids)
                         and len(set(unknown_ids)) == len(unknown_ids))

    # 2) honesty boundary: nothing final/censored, no canonical id, all pending_gs06
    bad = [a for a in fine.alerts if a.status not in ALLOWED_STATUS
           or a.canonical_event_id is not None or a.event_id is not None
           or not a.pending_gs06 or a.coverage_status != drv.PENDING_GS06]
    assert not bad, f"{len(bad)} alerts violate the GS-06 deferral boundary"
    assert all(a.source_snapshot == args.expected_snapshot for a in fine.alerts)

    # 3) durable checkpoint/restore across a mid-run save: split into two halves,
    #    persist after the first half, reload, finish — union must equal the
    #    whole-run alerts and nothing may be re-emitted (driver asserts).
    windows, min_e, flush_at = drv.plan_windows(clean_receipts, BASE_CLOCK, 60)
    cp0 = drv.initial_checkpoint(verified, min_gap_seconds=min_gap_seconds,
                                 allowed_lateness_seconds=allowed_lateness_seconds,
                                 base_clock=BASE_CLOCK, window_seconds=60,
                                 min_event=min_e, flush_at=flush_at)
    half = max(1, len(windows) // 2)
    part1, cp1 = drv.advance(verified, windows, cp0, count=half)
    with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as fh:
        ckpt_path = fh.name
    drv.save_checkpoint(ckpt_path, cp1)
    restored = drv.load_checkpoint(ckpt_path)
    checkpoint_roundtrip = (restored == cp1)
    part2, cp2 = drv.advance(verified, windows, restored, flush=True)
    resumed = tuple(sorted(part1 + part2, key=drv._alert_key))
    resume_matches_whole = (resumed == fine.alerts and cp2.states == fine.checkpoint.states)

    acq = sorted(a.acquisition_seconds for a in fine.alerts
                 if a.status == "provisional" and a.acquisition_seconds is not None)
    evidence = {
        "what": f"GS-09 file-source replay on a REAL bounded slice of the reviewed "
                f"{day} silver heard_at. Not a full day, Q1 baseline, or live feed; "
                "no final/censored/canonical id emitted.",
        "source": {
            "day": day,
            "generation": generation,
            "source_snapshot": args.expected_snapshot,
            "claimed_window": f"event_time_utc in [{window_start.isoformat()}, {window_end.isoformat()})",
            "observed_event_time_min": observed_min.isoformat(),
            "observed_event_time_max": observed_max.isoformat(),
            "window_validated": True,
        },
        "replay_params": {
            "min_gap_seconds": min_gap_seconds,
            "allowed_lateness_seconds": allowed_lateness_seconds,
            "note": "replay silence cadence, NOT the GS-06 coverage/gap threshold (GS-06 owns that)",
        },
        "rows_in_slice": len(receipts),
        "distinct_mmsi_in_slice": distinct_mmsi,
        "same_time_conflict_mmsi_deferred": len(conflict_mmsi),
        "same_time_conflict_rows_deferred": conflict_rows,
        "clean_mmsi_replayed": clean_mmsi,
        "rows_replayed": len(clean_receipts),
        "windows_at_60s": len(windows),
        "status_counts": status_counts(fine.alerts),
        "alerts_total": len(fine.alerts),
        "closed_unknown_alert_ids_count": len(unknown_ids),
        "acquisition_seconds": {
            "n": len(acq),
            "min": acq[0] if acq else None,
            "median": statistics.median(acq) if acq else None,
            "max": acq[-1] if acq else None,
        },
        "checks": {
            "schema_validated_frozen_15col": True,
            "single_source_snapshot_bound": True,
            "window_length_invariant_60s_vs_single": window_invariant,
            "no_final_or_censored_or_canonical_id": not bad,
            "checkpoint_save_restore_identical": checkpoint_roundtrip,
            "resume_equals_whole_run_no_reemit": resume_matches_whole,
            "batch_parity_matches_independent_recompute": batch_parity,
            "closed_unknown_alert_ids_present": unknown_ids_valid,
        },
        "timing_seconds": {"read": round(read_s, 2), "replay_two_windowings": round(replay_s, 2)},
    }
    evidence["status"] = "passed" if all(evidence["checks"].values()) else "failed"
    Path(args.out).write_text(json.dumps(evidence, indent=2, sort_keys=True) + "\n")
    print("GS09_REAL_REPLAY_EVIDENCE=" + json.dumps(evidence, sort_keys=True))
    Path(ckpt_path).unlink(missing_ok=True)
    return 0 if evidence["status"] == "passed" else 3


if __name__ == "__main__":
    raise SystemExit(main())
