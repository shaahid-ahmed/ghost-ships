#!/usr/bin/env python3
"""GS-09: bounded end-to-end file replay → GS-06 finalization pipeline.

Reads one verified silver ``heard_at`` Parquet slice, runs the per-MMSI replay
state machine, then passes the replay's closed-gap alerts straight through the
GS-06 seam adapter (``ghost_ships.detectors.gs06_replay_seam.finalize_replay``).
Records separate acquisition, processing and finalization stopwatch times and
writes an identifier-free receipt.

Bounded by design: a one-event-time-window slice (e.g. the first hour of a
published, reviewed silver generation) is sufficient to demonstrate the
complete pipeline.  It is NOT a full-day run, a live feed, a GS-10 baseline or
a production-quality throughput measurement.

Usage:
  python scripts/gs09_file_replay_seam_day.py \\
      --slice /path/to/heard_at_hour0.parquet \\
      --expected-snapshot 99d28685... \\
      --window-start 2024-01-02T00:00:00Z \\
      --window-end   2024-01-02T01:00:00Z \\
      --out docs/gs09_file_replay_seam_run.json
"""
from __future__ import annotations

import argparse
import json
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
import sys
sys.path.insert(0, str(ROOT / "src"))

import hashlib

from ghost_ships.detectors import coverage_gaps as cg
from ghost_ships.detectors.gs06_replay_seam import HeardRow, SeamError, finalize_replay
from ghost_ships.detectors.q1_pilot import load_thresholds
from ghost_ships.lake.event_identity import IdentityScope
from ghost_ships.replay import driver as drv


def _replay_config_hash(min_gap_seconds: int, allowed_lateness_seconds: int) -> str:
    """Deterministic 16-hex config id from the replay parameters (matches gs09_real_day_replay.py)."""
    blob = json.dumps({"min_gap_seconds": min_gap_seconds,
                       "allowed_lateness_seconds": allowed_lateness_seconds},
                      sort_keys=True).encode()
    return hashlib.sha256(blob).hexdigest()[:16]

_SHA = re.compile(r"[0-9a-f]{64}\Z")
_MMSI9 = re.compile(r"\b[0-9]{9}\b")


def _utc(value: str) -> datetime:
    t = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if t.tzinfo is None:
        raise ValueError(f"{value!r} must carry a UTC offset")
    return t.astimezone(timezone.utc)


def _derive_day(start: datetime, end: datetime) -> str:
    day = start.date()
    last = (end - timedelta(microseconds=1)).date()
    if day != last:
        raise ValueError(
            f"window [{start}, {end}) spans more than one UTC day; run one day at a time")
    return day.isoformat()


def _check_no_identifiers(text: str) -> None:
    hit = _MMSI9.search(text)
    if hit:
        raise ValueError(f"receipt contains a 9-digit identifier: {hit.group()!r}")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                  formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--slice", required=True,
                    help="Path to the heard_at Parquet slice (local file)")
    ap.add_argument("--expected-snapshot", required=True,
                    help="Expected source_snapshot SHA-256 (64 hex chars)")
    ap.add_argument("--window-start", required=True,
                    help="Slice window start, ISO-8601 UTC inclusive (validated against data)")
    ap.add_argument("--window-end", required=True,
                    help="Slice window end, ISO-8601 UTC exclusive (validated against data)")
    ap.add_argument("--config", default=str(ROOT / "configs/config.yaml"),
                    help="GS-06 config (coverage thresholds and config hash)")
    ap.add_argument("--min-gap-seconds", type=int, default=None,
                    help="Replay silence threshold; default derived from config (dark_gap_min_minutes × 60). "
                         "Must match the GS-06 coverage threshold or the seam will reject gaps.")
    ap.add_argument("--allowed-lateness-seconds", type=int, default=300)
    ap.add_argument("--out", required=True, help="Path to write the identifier-free receipt")
    args = ap.parse_args(argv)

    win_start = _utc(args.window_start)
    win_end = _utc(args.window_end)
    day_str = _derive_day(win_start, win_end)
    if not _SHA.fullmatch(args.expected_snapshot):
        raise SystemExit("--expected-snapshot must be 64 lowercase hex chars")

    cfg = load_thresholds(args.config)
    cov_params = cg._params(cfg)
    cov_chash = cg.config_hash(cov_params)
    # min_gap_seconds for the replay MUST match the GS-06 coverage threshold so the
    # seam can find the same gaps. Override any explicit --min-gap-seconds.
    cg_min_gap = int(cov_params["dark_gap_min_minutes"] * 60)
    if args.min_gap_seconds is not None and args.min_gap_seconds != cg_min_gap:
        import warnings
        warnings.warn(
            f"--min-gap-seconds={args.min_gap_seconds} overridden to {cg_min_gap} "
            f"(dark_gap_min_minutes={cov_params['dark_gap_min_minutes']} from config); "
            "replay and seam thresholds must agree.",
            stacklevel=2,
        )
    min_gap_seconds = cg_min_gap
    # The replay scope config_hash MUST equal the GS-06 coverage config_hash so that
    # alert_ids minted by replay.state agree with what the seam expects.
    replay_chash = cov_chash

    # ── 1. ACQUISITION: read + validate ─────────────────────────────────────
    t_acq = time.monotonic()
    import pyarrow.parquet as pq
    table = pq.read_table(args.slice)
    raw_rows = table.to_pylist()
    verified, receipts = drv.read_heard_at_day(
        args.slice,
        config_hash=replay_chash,
        expected_snapshot=args.expected_snapshot,
    )
    # Validate window against data (fail closed if any receipt falls outside)
    win_lo, win_hi = None, None
    for r in receipts:
        t = r.event_time_utc
        if not (win_start <= t < win_end):
            raise SystemExit(
                f"Receipt (mmsi=REDACTED, t={t.isoformat()}) is outside the claimed window "
                f"[{win_start.isoformat()}, {win_end.isoformat()}); "
                "slice does not match the declared time window")
        win_lo = t if win_lo is None else min(win_lo, t)
        win_hi = t if win_hi is None else max(win_hi, t)
    # Build HeardRow list for the seam (lat/lon may be None for non-position rows)
    seam_rows = []
    for r in raw_rows:
        t_ev = r["event_time_utc"]
        if t_ev.tzinfo is None:
            t_ev = t_ev.replace(tzinfo=timezone.utc)
        seam_rows.append(HeardRow(
            mmsi=str(r["mmsi"]),
            t=int(t_ev.timestamp()),
            row_key=str(r["source_row_key"]),
            lat=r.get("latitude"),
            lon=r.get("longitude"),
        ))
    acq_seconds = time.monotonic() - t_acq

    snapshot = verified.scope.source_snapshot

    # ── 2. PROCESSING: filter same-time conflicts, run the replay state machine ─
    # Real AIS has same-event-time receipts per MMSI. The single-MMSI replay state
    # fails closed on them; set aside conflicting MMSIs whole (never drop silently).
    by_mmsi: dict[str, list] = {}
    for r in receipts:
        by_mmsi.setdefault(r.mmsi, []).append(r)
    conflict_mmsis = []
    clean_receipts_list = []
    for mmsi, rs in by_mmsi.items():
        times = [x.event_time_utc for x in rs]
        if len(set(times)) != len(times):
            conflict_mmsis.append(mmsi)
        else:
            clean_receipts_list.extend(rs)
    clean_receipts = tuple(sorted(clean_receipts_list,
                                  key=lambda r: (r.mmsi, r.event_time_utc, r.source_row_key)))
    # Also filter seam_rows to match
    conflict_set = set(conflict_mmsis)
    clean_seam_rows = [r for r in seam_rows if r.mmsi not in conflict_set]

    t_proc = time.monotonic()
    result = drv.replay_day(
        verified, clean_receipts,
        min_gap_seconds=min_gap_seconds,
        allowed_lateness_seconds=args.allowed_lateness_seconds,
        base_clock=datetime(2026, 12, 14, 0, 0, tzinfo=timezone.utc),
        window_seconds=3600,
    )
    proc_seconds = time.monotonic() - t_proc

    # Batch parity cross-check (independent oracle)
    expected_keys = drv.batch_alerts(
        verified, clean_receipts,
        min_gap_seconds=min_gap_seconds,
        allowed_lateness_seconds=args.allowed_lateness_seconds,
    )
    actual_keys = drv.replay_parity_keys(result)
    batch_parity_ok = actual_keys == expected_keys

    status_counts: dict[str, int] = {}
    for a in result.alerts:
        status_counts[a.status] = status_counts.get(a.status, 0) + 1

    # ── 3. FINALIZATION: run the GS-06 seam adapter ──────────────────────────
    seam_scope = IdentityScope(snapshot, cov_chash, cg.DETECTOR, cg.DETECTOR_VERSION)
    t_fin = time.monotonic()
    try:
        fin = finalize_replay(
            seam_scope, cfg, clean_seam_rows, result.alerts,
            window_start=int(win_start.timestamp()),
            window_end=int(win_end.timestamp()),
            available_days={day_str},
            allowed_lateness_seconds=args.allowed_lateness_seconds,
        )
        fin_error = None
    except SeamError as exc:
        fin = {"events": [], "held": [], "metrics": {}}
        fin_error = str(exc)
    fin_seconds = time.monotonic() - t_fin

    # ── 4. Build identifier-free receipt ────────────────────────────────────
    receipt = {
        "kind": "gs09_file_replay_seam_run",
        "scope": "GS-09 T4: end-to-end bounded file replay → GS-06 seam finalization",
        "source": {
            "slice": Path(args.slice).name,
            "source_snapshot": snapshot,
            "source_generation": f"silver-{day_str}",
            "window_start": win_start.isoformat(),
            "window_end": win_end.isoformat(),
            "day": day_str,
            "observed_min_event_time": win_lo.isoformat() if win_lo else None,
            "observed_max_event_time": win_hi.isoformat() if win_hi else None,
        },
        "rows": {
            "total": len(receipts),
            "clean": len(clean_receipts),
            "conflict_mmsis_deferred": len(conflict_mmsis),
            "conflict_rows_deferred": len(receipts) - len(clean_receipts),
        },
        "metrics": {
            "acquisition_seconds": round(acq_seconds, 3),
            "processing_seconds": round(proc_seconds, 3),
            "finalization_seconds": round(fin_seconds, 3),
        },
        "replay": {
            "transitions_total": len(result.alerts),
            "by_status": status_counts,
            "batch_parity_matches_independent_recompute": batch_parity_ok,
        },
        "finalization": fin.get("metrics", {}),
        "finalization_error": fin_error,
        "caveats": [
            "One event-time window of one day; not a full-day run, live feed, GS-10 baseline or production throughput measurement.",
            f"available_days={{{repr(day_str)}}}: no baseline days supplied, so all finalized events have coverage_status='unknown'. This is correct and expected for a single-day bounded run.",
            "Acquisition time includes PyArrow Parquet read + schema validation + HeardRow/Receipt construction; not a network or HDFS measurement.",
            "Processing time is the in-memory per-MMSI replay state machine; not a Spark/YARN run.",
            "Finalization time is the pure-Python seam adapter; not a cluster run.",
            "finalization_seconds in Transition objects stays None by design (file replay; replay.state does not set it).",
        ],
        "checks": {
            "batch_parity_matches_independent_recompute": batch_parity_ok,
            "finalization_balance": (
                fin.get("metrics", {}).get("finalized", 0)
                + fin.get("metrics", {}).get("held", 0)
                == fin.get("metrics", {}).get("closed_gaps", -1)
            ) if fin_error is None else False,
            "no_final_or_censored_from_replay": all(
                a.status not in ("final", "censored") for a in result.alerts
            ),
            "identifier_free": True,  # verified below
        },
        "status": "passed" if (batch_parity_ok and fin_error is None and
                               fin.get("metrics", {}).get("finalized", 0)
                               + fin.get("metrics", {}).get("held", 0)
                               == fin.get("metrics", {}).get("closed_gaps", -1)) else "failed",
    }

    text = json.dumps(receipt, indent=1, sort_keys=True)
    _check_no_identifiers(text)  # raises if any 9-digit MMSI leaks through

    out = Path(args.out)
    out.write_text(text + "\n")
    print(f"gs09_file_replay_seam_day: {receipt['status']}")
    print(f"  rows={len(receipts)}  "
          f"replay_transitions={len(result.alerts)}  "
          f"finalized={fin.get('metrics',{}).get('finalized',0)}  "
          f"held={fin.get('metrics',{}).get('held',0)}")
    print(f"  acq={acq_seconds:.2f}s  proc={proc_seconds:.2f}s  fin={fin_seconds:.2f}s")
    if fin_error:
        print(f"  SEAM ERROR: {fin_error}")
    return 0 if receipt["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
