#!/usr/bin/env python3
"""GS-17 (U2 slice): private display extract for one reviewed GS-07 close-pair day.

    spark-submit ... scripts/gs07_display_extract.py --positions hdfs:///.../positions \\
        --source-date 2024-01-02 --region ny_bight --code-sha <sha> \\
        --expect-events-sha256 <events.sha256 of the reviewed GS-07 receipt> \\
        --receipt display_receipt.json --display display.jsonl

Re-reads the day with the same reader as ``scripts/gs07_silver_day.py``
(``close_pairs_silver.select_fixes``) and re-runs ``close_pairs_day.run_day`` the same way. It
writes nothing unless the re-derived segments serialize to exactly the reviewed ``events.jsonl``
digest, so the extract describes the reviewed segments and the GS-07 evidence is unchanged.
It does not write an events file.

Writes two files, refusing to overwrite either:
* ``--display``: one ``close_pair_display`` record per segment WITH vessel identifiers and the
  closest-approach fixes. Keep it private (cluster home or a git-ignored path); never commit it.
* ``--receipt``: identifier-free digests and counts, plus the application id. Pair it with a
  saved ``yarn application -status`` showing SUCCEEDED.

Proximity only: nothing here scores or interprets a segment; port context is ``unknown``.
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
from ghost_ships.ui import close_pair_display as disp  # noqa: E402

ENCOUNTER_KEYS = ("encounter_max_meters", "encounter_max_knots", "encounter_min_hours",
                  "encounter_time_tolerance_seconds", "encounter_max_contact_gap_minutes",
                  "encounter_candidate_bin_minutes", "encounter_unknown_port_policy",
                  "encounter_silver_max_rows", "encounter_parity_max_fixes")


def _write_new(path: Path, text: str, mode: int) -> None:
    """Atomic create with ``mode``; never replaces an existing file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    with os.fdopen(fd, "w") as fh:
        fh.write(text)
    os.chmod(tmp, mode)
    try:
        os.link(tmp, path)  # fails if path exists
    finally:
        os.unlink(tmp)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--positions", required=True, help="silver/positions day (hdfs:// or local Parquet)")
    ap.add_argument("--source-date", required=True)
    ap.add_argument("--region", required=True, choices=sorted(q1.REGIONS))
    ap.add_argument("--expect-events-sha256", required=True,
                    help="events.sha256 from the reviewed GS-07 receipt for this day")
    ap.add_argument("--receipt", required=True, help="identifier-free display receipt JSON (new file)")
    ap.add_argument("--display", required=True, help="PRIVATE display JSONL with MMSIs (new file)")
    ap.add_argument("--config", default=str(ROOT / "configs/config.yaml"))
    ap.add_argument("--window-minutes", type=int, default=60)
    ap.add_argument("--code-sha", required=True, help="git commit of the code being run")
    args = ap.parse_args(argv)
    receipt_path, display_path = Path(args.receipt), Path(args.display)
    for path in (receipt_path, display_path):
        if path.exists():
            print(f"refusing to overwrite {path}", file=sys.stderr)
            return 1

    cfg = q1.load_thresholds(args.config)
    missing = [k for k in ENCOUNTER_KEYS if k not in cfg]
    if missing:
        print(f"config lacks {missing}", file=sys.stderr)
        return 1
    used = {k: cfg[k] for k in ENCOUNTER_KEYS}
    p = cp.ClosePairParams.from_config(cfg)
    region = q1.Region(args.region, **q1.REGIONS[args.region], margin_km=0)
    box, core = cpd.selection_box(region, p), cpd.core_box(region)
    day_start = int(datetime.combine(date.fromisoformat(args.source_date), datetime.min.time(),
                                     tzinfo=timezone.utc).timestamp())

    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName("gs07-display-extract")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    t0 = time.monotonic()
    try:
        fixes, selection = cps.select_fixes(spark.read.parquet(args.positions),
                                            source_date=args.source_date, box=box,
                                            max_knots=p.max_knots,
                                            max_rows=cfg["encounter_silver_max_rows"])
        run = cpd.run_day(fixes, p, day_start, window_s=args.window_minutes * 60)
        events = disp.events_text(run["segments"])
        events_sha = hashlib.sha256(events.encode()).hexdigest()
        if events_sha != args.expect_events_sha256:
            raise ValueError(f"re-derived events sha256 {events_sha} differs from the "
                             f"reviewed {args.expect_events_sha256}")
        records = disp.display_records(run["segments"], fixes)
    except ValueError as exc:
        print(f"refusing, nothing written: {exc}", file=sys.stderr)
        return 1
    text = disp.display_text(records)
    receipt = disp.display_receipt(records, text, events_text=events)
    receipt.update({
        "status": "gs07_display_ok_pair_with_yarn_status",
        "application_id": spark.sparkContext.applicationId,
        "master": spark.sparkContext.master,
        "spark_version": spark.version,
        "code_sha": args.code_sha,
        "input_positions": args.positions,
        "source_date": args.source_date,
        "source_snapshot": selection["source_snapshot"],
        "region": {"name": region.name, "core": core, "selection_box": box},
        "thresholds": used,
        "config_hash": cg.config_hash(used),
        "window_minutes": args.window_minutes,
        "selected_fixes": selection["selected"],
        "seconds": {"total": round(time.monotonic() - t0, 1)},
    })
    try:
        _write_new(display_path, text, 0o600)
        _write_new(receipt_path, json.dumps(receipt, indent=2, sort_keys=True) + "\n", 0o644)
    except FileExistsError as exc:
        print(f"refusing to overwrite: {exc}", file=sys.stderr)
        return 1
    print(json.dumps({k: receipt[k] for k in ("status", "application_id", "events", "display")},
                     sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
