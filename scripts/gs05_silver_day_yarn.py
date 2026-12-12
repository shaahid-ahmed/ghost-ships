#!/usr/bin/env python3
"""GS-05 bounded one-day silver on YARN/HDFS: project typed bronze -> heard_at/positions.

Reads one complete typed bronze day (Parquet on HDFS), runs the frozen
``project_silver_day`` Spark projection, writes both silver branches to a
unique HDFS run directory with ``errorifexists`` (no clobber), then reads each
branch back and checks exact row counts and the frozen column list. Emits a
receipt JSON with the application id, input/output paths, counts and schemas.

This driver does NOT self-certify success: pair the emitted ``application_id``
with a saved ``yarn application -status <id>`` (SUCCEEDED) as inspectable
evidence. No full-year or capacity claim is implied by a single bounded day.
"""
from __future__ import annotations

import argparse
import json
import sys

from ghost_ships.lake.silver_day import _SCHEMA  # frozen (name, type) per branch
from ghost_ships.lake.silver_spark import project_silver_day

BRANCHES = ("heard_at", "positions")


def _columns(frame):
    return tuple((f.name, f.dataType.simpleString()) for f in frame.schema)


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--bronze", required=True, help="hdfs:// path to typed bronze.parquet day")
    p.add_argument("--out", required=True, help="unique hdfs:// run directory (must not exist)")
    p.add_argument("--source-date", required=True)
    p.add_argument("--source-sha256", required=True)
    p.add_argument("--source-snapshot", required=True)
    p.add_argument("--max-records", type=int, required=True)
    p.add_argument("--expected-heard-at", type=int, required=True)
    p.add_argument("--expected-positions", type=int, required=True)
    p.add_argument("--receipt", required=True, help="local path for the receipt JSON")
    args = p.parse_args(argv)

    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.appName("gs05-silver-day-yarn")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    app_id = spark.sparkContext.applicationId
    master = spark.sparkContext.master
    try:
        bronze = spark.read.parquet(args.bronze)
        views = project_silver_day(bronze, source_date=args.source_date,
                                   source_sha256=args.source_sha256,
                                   source_snapshot=args.source_snapshot,
                                   max_records=args.max_records)
        expected = {"heard_at": args.expected_heard_at, "positions": args.expected_positions}
        for branch in BRANCHES:
            got = tuple((n, t) for n, t in _columns(views[branch]))
            if got != _SCHEMA[branch]:
                raise SystemExit(f"{branch} projected schema differs from frozen contract: {got}")
            views[branch].write.mode("errorifexists").parquet(f"{args.out}/{branch}")

        counts, schemas = {}, {}
        for branch in BRANCHES:
            back = spark.read.parquet(f"{args.out}/{branch}")
            got = tuple((n, t) for n, t in _columns(back))
            if got != _SCHEMA[branch]:
                raise SystemExit(f"{branch} read-back schema differs: {got}")
            n = back.count()
            if n != expected[branch]:
                raise SystemExit(f"{branch} read-back count {n} != expected {expected[branch]}")
            counts[branch] = n
            schemas[branch] = list(_SCHEMA[branch])

        receipt = {
            "status": "silver_day_yarn_readback_ok_not_published_lake",
            "application_id": app_id, "master": master,
            "spark_version": spark.version,
            "input_bronze": args.bronze, "output_run_dir": args.out,
            "source_date": args.source_date, "source_sha256": args.source_sha256,
            "source_snapshot": args.source_snapshot, "max_records": args.max_records,
            "counts": counts, "schemas": schemas,
            "note": ("Single bounded day; application_id must be paired with a saved "
                     "`yarn application -status` showing SUCCEEDED. Not a published "
                     "selected-snapshot lake and not annual-capacity evidence."),
        }
    finally:
        spark.stop()

    with open(args.receipt, "w") as fh:
        json.dump(receipt, fh, indent=2, sort_keys=True)
        fh.write("\n")
    print(json.dumps(receipt, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
