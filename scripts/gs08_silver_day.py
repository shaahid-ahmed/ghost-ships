#!/usr/bin/env python3
"""GS-08 bounded one-day identity/position-evidence run from a persisted GS-05 silver day.

    spark-submit ... scripts/gs08_silver_day.py --positions hdfs:///.../positions \\
        --source-date 2024-01-02 --receipt r.json --events e.jsonl

Reads the positions day with ``identity_evidence_silver.select_positions_day`` (frozen
schema, UTC times formatted on the JVM, whole-day row cap, one snapshot only), then runs
``identity_evidence_spark.check_identity_evidence_spark`` (MMSI-partitioned, tested for exact
parity with the pure-Python reference).

Writes two files, refusing to overwrite either:
* ``--events``: one JSON line per evidence record (duplicate/conflict/speed-edge/isolated-jump/
  multi-track/split-pattern) WITH the MMSI. Keep it private (HDFS home or a git-ignored path);
  never commit it.
* ``--receipt``: identifier-free counts, params, limitations and the application id.

The receipt does not self-certify: pair its ``application_id`` with a saved
``yarn application -status`` showing SUCCEEDED. This is one bounded day; it does not carry
track state across days (GS-09) and is not a calibrated-threshold run.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
if (ROOT / "src").is_dir():
    sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.detectors import identity_evidence as ie  # noqa: E402
from ghost_ships.detectors import identity_evidence_silver as ies  # noqa: E402
from ghost_ships.detectors import identity_evidence_spark as iesp  # noqa: E402
from ghost_ships.detectors import q1_pilot as q1  # noqa: E402

CONFIG_KEYS = ("teleport_max_knots", "identity_clock_tolerance_seconds", "clone_window_minutes",
              "clone_min_separation_meters", "clone_min_track_fixes", "clone_min_alternations",
              "identity_episode_max_gap_minutes")


def _write_new(path: Path, text: str) -> None:
    """Atomic create; never replaces an existing file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    with os.fdopen(fd, "w") as fh:
        fh.write(text)
    try:
        os.link(tmp, path)  # fails if path exists
    finally:
        os.unlink(tmp)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--positions", required=True, help="silver/positions day (hdfs:// or local Parquet)")
    ap.add_argument("--source-date", required=True)
    ap.add_argument("--receipt", required=True, help="identifier-free receipt JSON (new file)")
    ap.add_argument("--events", required=True, help="PRIVATE evidence-record JSONL with MMSIs (new file)")
    ap.add_argument("--config", default=str(ROOT / "configs/config.yaml"))
    ap.add_argument("--max-rows", type=int, default=2_000_000, help="cap on the whole day's rows")
    ap.add_argument("--max-records-per-mmsi", type=int, default=200_000)
    ap.add_argument("--num-partitions", type=int, default=None)
    ap.add_argument("--code-sha", default=None, help="git commit of the code being run, for the receipt")
    args = ap.parse_args(argv)
    receipt_path, events_path = Path(args.receipt), Path(args.events)
    for path in (receipt_path, events_path):
        if path.exists():
            print(f"refusing to overwrite {path}", file=sys.stderr)
            return 1

    cfg = q1.load_thresholds(args.config)
    missing = [k for k in CONFIG_KEYS if k not in cfg]
    if missing:
        print(f"config lacks {missing}", file=sys.stderr)
        return 1
    params = ie.params_from_config(cfg)

    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName("gs08-silver-day")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    t0 = time.monotonic()
    try:
        df, selection = ies.select_positions_day(spark.read.parquet(args.positions),
                                                  source_date=args.source_date,
                                                  max_rows=args.max_rows)
        t_read = time.monotonic() - t0
        result = iesp.check_identity_evidence_spark(
            df, params, max_records_per_mmsi=args.max_records_per_mmsi,
            num_partitions=args.num_partitions)
        t_run = time.monotonic() - t0 - t_read
    except ValueError as exc:
        print(f"run failed closed: {exc}", file=sys.stderr)
        return 1

    records = []
    for kind in ("duplicates", "conflicts", "speed_edges", "isolated_jumps", "multi_track",
                "split_patterns"):
        for rec in result[kind]:
            records.append(dict(rec, evidence_kind=kind))
    records.sort(key=lambda r: (r["mmsi"], r["event_id"]))
    events_text = "".join(json.dumps(r, sort_keys=True) + "\n" for r in records)

    used = {k: cfg[k] for k in CONFIG_KEYS}
    receipt = {
        "status": "gs08_silver_day_ok_pair_with_yarn_status",
        "note": ("One bounded day, MMSI-partitioned, parity-tested against the pure-Python "
                 "reference. Candidates for review only; no cross-window/cross-day state "
                 "(GS-09), no class-sensitive or calibrated thresholds."),
        "application_id": spark.sparkContext.applicationId,
        "master": spark.sparkContext.master,
        "spark_version": spark.version,
        "code_sha": args.code_sha,
        "input_positions": args.positions,
        "source_date": args.source_date,
        "detector": result["detector"], "detector_version": result["detector_version"],
        "config_hash": result["config_hash"],
        "thresholds": used,
        "max_rows": args.max_rows,
        "max_records_per_mmsi": args.max_records_per_mmsi,
        "num_partitions": args.num_partitions,
        "selection": selection,
        "counts": result["counts"],
        "source_snapshots": result["source_snapshots"],
        "params": result["params"],
        "limitations": result["limitations"],
        "events": {"count": len(records),
                   "sha256": hashlib.sha256(events_text.encode()).hexdigest(),
                   "contains_vessel_identifiers": True},
        "seconds": {"read_select": round(t_read, 1), "run": round(t_run, 1),
                    "total": round(time.monotonic() - t0, 1)},
    }
    try:
        _write_new(events_path, events_text)
        _write_new(receipt_path, json.dumps(receipt, indent=2, sort_keys=True) + "\n")
    except FileExistsError as exc:
        print(f"refusing to overwrite: {exc}", file=sys.stderr)
        return 1
    print(json.dumps({k: receipt[k] for k in ("status", "application_id", "selection", "counts")}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
