#!/usr/bin/env python3
"""GS-07 bounded one-day close-pair run from a persisted GS-05 silver/positions day.

    spark-submit ... scripts/gs07_silver_day.py --positions hdfs:///.../positions \\
        --source-date 2024-01-02 --region ny_bight --receipt r.json --events e.jsonl

Reads the positions day with ``close_pairs_silver.select_fixes`` (frozen schema, UTC times
formatted on the JVM, study box widened by the contact radius, speed filter equal to the
reference screen, hard row cap), runs ``close_pairs_day.run_day`` over contiguous windows,
and runs two parity checks, both of which must pass:
* ``parity``: the bucketed covering vs a literal all-pairs oracle on the busiest window.
* ``day_parity``: every contact held in the day's segments vs a time-sweep oracle over all
  selected fixes (no spatial grid, windows or carry), so window boundaries are covered too.

Writes two files, refusing to overwrite either:
* ``--events``: one JSON line per segment WITH vessel identifiers. Keep it private
  (HDFS home or a git-ignored path); never commit it.
* ``--receipt``: identifier-free counts, profiles, parity and the application id.

The receipt does not self-certify: pair its ``application_id`` with a saved
``yarn application -status`` showing SUCCEEDED. Exit status is nonzero if either parity fails.
Every segment is a candidate for review; port context is ``unknown``.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timezone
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
from ghost_ships.detectors import close_pairs as cp  # noqa: E402
from ghost_ships.detectors import close_pairs_day as cpd  # noqa: E402
from ghost_ships.detectors import close_pairs_silver as cps  # noqa: E402
from ghost_ships.detectors import coverage_gaps as cg  # noqa: E402
from ghost_ships.detectors import q1_pilot as q1  # noqa: E402

ENCOUNTER_KEYS = ("encounter_max_meters", "encounter_max_knots", "encounter_min_hours",
                  "encounter_time_tolerance_seconds", "encounter_max_contact_gap_minutes",
                  "encounter_candidate_bin_minutes", "encounter_unknown_port_policy",
                  "encounter_silver_max_rows", "encounter_parity_max_fixes")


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
    ap.add_argument("--region", required=True, choices=sorted(q1.REGIONS))
    ap.add_argument("--receipt", required=True, help="identifier-free receipt JSON (new file)")
    ap.add_argument("--events", required=True, help="PRIVATE segments JSONL with MMSIs (new file)")
    ap.add_argument("--config", default=str(ROOT / "configs/config.yaml"))
    ap.add_argument("--window-minutes", type=int, default=60,
                    help="execution window; does not change the result")
    ap.add_argument("--parity-minutes", type=int, default=10, help="length of the parity window")
    ap.add_argument("--code-sha", default=None, help="git commit of the code being run, for the receipt")
    args = ap.parse_args(argv)
    receipt_path, events_path = Path(args.receipt), Path(args.events)
    for path in (receipt_path, events_path):
        if path.exists():
            print(f"refusing to overwrite {path}", file=sys.stderr)
            return 1

    cfg = q1.load_thresholds(args.config)
    missing = [k for k in ENCOUNTER_KEYS if k not in cfg]
    if missing:
        print(f"config lacks {missing}", file=sys.stderr)
        return 1
    p = cp.ClosePairParams.from_config(cfg)
    region = q1.Region(args.region, **q1.REGIONS[args.region], margin_km=0)
    box, core = cpd.selection_box(region, p), cpd.core_box(region)
    day_start = int(datetime.combine(date.fromisoformat(args.source_date), datetime.min.time(),
                                     tzinfo=timezone.utc).timestamp())

    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName("gs07-silver-day")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    t0 = time.monotonic()
    try:
        fixes, selection = cps.select_fixes(spark.read.parquet(args.positions),
                                            source_date=args.source_date, box=box,
                                            max_knots=p.max_knots,
                                            max_rows=cfg["encounter_silver_max_rows"])
        t_read = time.monotonic() - t0
        run = cpd.run_day(fixes, p, day_start, window_s=args.window_minutes * 60)
        t_run = time.monotonic() - t0 - t_read
        start = cpd.busiest_window(fixes, day_start, args.parity_minutes * 60)
        parity = cpd.parity_window(fixes, p, start, start + args.parity_minutes * 60,
                                   max_fixes=cfg["encounter_parity_max_fixes"])
        t_parity = time.monotonic()
        day_parity = cpd.day_parity(run, fixes, p)
        t_day_parity = time.monotonic() - t_parity
    except ValueError as exc:
        print(f"run failed closed: {exc}", file=sys.stderr)
        return 1

    events_text = "".join(json.dumps(cpd.segment_record(s), sort_keys=True) + "\n"
                          for s in sorted(run["segments"], key=lambda s: (s.start, s.mmsi_a, s.mmsi_b)))
    used = {k: cfg[k] for k in ENCOUNTER_KEYS}
    ok = parity["equal"] and day_parity["equal"]
    receipt = {
        "status": "gs07_silver_day_ok_pair_with_yarn_status" if ok else "gs07_parity_failed",
        "note": ("One bounded day and region. Candidates for review only; port context unknown. "
                 "Pair application_id with a saved `yarn application -status` (SUCCEEDED)."),
        "application_id": spark.sparkContext.applicationId,
        "master": spark.sparkContext.master,
        "spark_version": spark.version,
        "code_sha": args.code_sha,
        "input_positions": args.positions,
        "source_date": args.source_date,
        "region": {"name": region.name, "core": core, "selection_box": box},
        "thresholds": used,
        "config_hash": cg.config_hash(used),
        "window_minutes": args.window_minutes,
        "selection": selection,
        "summary": cpd.summarize(run, fixes, core),
        "parity": parity,
        "day_parity": day_parity,
        "events": {"count": len(run["segments"]),
                   "sha256": hashlib.sha256(events_text.encode()).hexdigest(),
                   "contains_vessel_identifiers": True},
        "seconds": {"read_select": round(t_read, 1), "run_day": round(t_run, 1),
                    "day_parity": round(t_day_parity, 1),
                    "total": round(time.monotonic() - t0, 1)},
    }
    try:
        _write_new(events_path, events_text)
        _write_new(receipt_path, json.dumps(receipt, indent=2, sort_keys=True) + "\n")
    except FileExistsError as exc:
        print(f"refusing to overwrite: {exc}", file=sys.stderr)
        return 1
    print(json.dumps({k: receipt[k] for k in ("status", "application_id", "selection")}))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
