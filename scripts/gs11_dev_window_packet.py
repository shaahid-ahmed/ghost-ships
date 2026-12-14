#!/usr/bin/env python3
"""Build the GS-11 development-window silver-position packet from a persisted GS-05 day.

    spark-submit ... gs11_dev_window_packet.py \\
        --positions hdfs:///tmp/ghost-ships-share-sn4272-vv2466-2024-01-02/positions \\
        --source-date 2024-01-02 \\
        --window-start 2024-01-02T00:00:00Z --window-end 2024-01-02T01:00:00Z \\
        --out dev-window-packet.json

Reads the day with ``identity_evidence_silver.select_positions_day`` (the same frozen-schema,
UTC-session, whole-day validation GS-08 uses -- not a new reader), then filters to one bounded
UTC window and collects the window's rows to the driver as one JSON packet:

    {"population": "development", "source_snapshot": "...", "window_start": "...Z",
     "window_end": "...Z", "rows": [{"mmsi": ..., "event_time_utc": ..., ...}, ...]}

Each row has exactly ``identity_evidence_spark.POSITION_FIELDS``: mmsi, event_time_utc,
longitude, latitude, source_row_key, source_snapshot, source_file, source_sha256, date,
source_date, schema_version, sog_knots, qc_flags, same_time_conflict, duplicate_multiplicity.

**There is no frozen development/holdout split for this project yet** (see
configs/config.yaml; GS-10 owns freezing that protocol and is still `planned`). The window
below reuses GS-09's bounded real-data precedent (the first event-time hour) only for
consistency with gs08_dev_window_slice.py -- it is NOT an authoritative boundary. This packet
still contains full silver-position rows (mmsi, lat/lon, etc.); handle it exactly like the
GS-08 events.jsonl it's paired with: private, HDFS/ACL'd sharing only, never committed.

Fails closed (refuses a partial packet) above ``--max-window-rows``, same philosophy as
GS-08's whole-day cap.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
import tempfile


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
    ap = argparse.ArgumentParser(description=__doc__,
                                  formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--positions", required=True, help="silver/positions day (hdfs:// or local)")
    ap.add_argument("--source-date", required=True)
    ap.add_argument("--window-start", required=True, help="e.g. 2024-01-02T00:00:00Z")
    ap.add_argument("--window-end", required=True, help="e.g. 2024-01-02T01:00:00Z (exclusive)")
    ap.add_argument("--out", required=True, help="PRIVATE packet JSON (new file)")
    ap.add_argument("--max-rows", type=int, default=8_000_000, help="whole-day cap (passed through)")
    ap.add_argument("--max-window-rows", type=int, default=1_000_000,
                     help="cap on the bounded window itself; refuses a partial packet above it")
    ap.add_argument("--population", default="development")
    args = ap.parse_args(argv)

    out_path = Path(args.out)
    if out_path.exists():
        print(f"refusing to overwrite {out_path}", file=sys.stderr)
        return 1
    if not args.window_start < args.window_end:
        print("window_start must be < window_end", file=sys.stderr)
        return 1

    ROOT = Path(__file__).resolve().parents[1]
    if (ROOT / "src").is_dir():
        sys.path.insert(0, str(ROOT / "src"))
    from ghost_ships.detectors import identity_evidence_silver as ies

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    spark = (SparkSession.builder.appName("gs11-dev-window-packet")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        df, selection = ies.select_positions_day(spark.read.parquet(args.positions),
                                                  source_date=args.source_date,
                                                  max_rows=args.max_rows)
        windowed = df.filter((F.col("event_time_utc") >= F.lit(args.window_start)) &
                              (F.col("event_time_utc") < F.lit(args.window_end)))
        window_count = windowed.agg(F.count(F.lit(1)).alias("n")).first()["n"]
        if window_count > args.max_window_rows:
            print(f"run failed closed: window has {window_count} rows, exceeds "
                  f"max_window_rows {args.max_window_rows}; no partial result", file=sys.stderr)
            return 1
        rows = [r.asDict() for r in windowed.collect()]
    except ValueError as exc:
        print(f"run failed closed: {exc}", file=sys.stderr)
        return 1

    packet = {
        "population": args.population,
        "source_snapshot": selection["source_snapshot"],
        "window_start": args.window_start,
        "window_end": args.window_end,
        "source_date": args.source_date,
        "day_input_rows": selection["input_rows"],
        "rows": rows,
    }
    _write_new(out_path, json.dumps(packet, sort_keys=True) + "\n")
    print(f"wrote {len(rows)} rows in [{args.window_start}, {args.window_end}) to {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
