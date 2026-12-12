#!/usr/bin/env python3
"""GS-06: run the heard_at reader on one real published day and compare it with the raw loader.

Reads a published GS-05 ``silver/heard_at`` table with ``q1_silver_input.receipts_df_from_heard_at``
(every row of the day goes through the reader's contract checks; one violation fails the run) and
the same day's raw NOAA file with ``q1_spark_input.load_receipts_spark`` (the path the YARN pilot
and February month ran on), then compares the two receipt multisets for that day as a single
evaluation day with no baseline. The day must be the one the table was built from: the raw file's
consumed SHA-256, the table's ``source_sha256`` and ``--source-sha256`` must all agree, and every
row must carry ``--source-snapshot``.

Writes an aggregate JSON record (counts, digests, timings; no vessel identifiers). Equal receipt
multisets mean the detector gets identical input from either path; the comparison does not run
detection (one day with no baseline would only produce ``unknown``), and it covers one day, not a
Q1 window.

  spark-submit --master local[2] --py-files ghost_ships.zip q1_silver_real_check.py \\
    --heard-at hdfs:///tmp/<share>/heard_at --raw file:///<dir>/ais-2024-01-02.csv.zst \\
    --day 2024-01-02 --source-sha256 <64-hex> --source-snapshot <64-hex> --out q1_silver_real_check.json
"""
from __future__ import annotations

import argparse
import json
import platform
import sys
import time

KEY = ("mmsi", "t", "lat", "lon")


def run(spark, *, heard_at, raw, day, source_sha256, source_snapshot, region=None) -> dict:
    from pyspark.sql import functions as F

    from ghost_ships.detectors import q1_pilot as q1
    from ghost_ships.detectors import q1_silver_input as qs
    from ghost_ships.detectors import q1_spark_input as qsi

    region = region or q1.Region("ny_bight", **q1.REGIONS["ny_bight"], margin_km=10.0)
    rec = {"kind": "q1_silver_real_check", "day": day, "region": region.name,
           "declared": {"source_sha256": source_sha256, "source_snapshot": source_snapshot},
           "spark_version": spark.version, "master": spark.sparkContext.master,
           "application_id": spark.sparkContext.applicationId, "python": platform.python_version(),
           "seconds": {}, "checks": {}, "status": "failed"}
    try:
        t0 = time.time()
        table = spark.read.parquet(heard_at)
        rec["table_rows"] = table.count()
        rec["table_rows_on_day"] = table.where(F.col("date") == day).count()
        silver, silver_sources = qs.receipts_df_from_heard_at(table, region, [day], [])
        rec["checks"]["silver_contract_passed"] = True  # the reader raised on any violation
        snapshots = sorted(r[0] for r in table.where(F.col("date") == day)
                           .select("source_snapshot").distinct().limit(2).collect())
        lat, lon = F.col("latitude"), F.col("longitude")
        core = (lat >= region.south) & (lat <= region.north) & (lon >= region.west) & (lon <= region.east)
        rec["silver_focal_vessels"] = (table.where((F.col("date") == day) & F.col("has_valid_position") & core)
                                       .select("mmsi").distinct().count())
        silver = silver.persist()
        rec["silver_receipts"] = silver.count()
        rec["seconds"]["silver_read_check_select"] = round(time.time() - t0, 1)

        t1 = time.time()
        raw_df, stats, raw_sources, parsed = qsi.load_receipts_spark(spark, [raw], region, [day], [])
        raw_df = raw_df.select(*KEY).persist()
        rec["raw_receipts"] = raw_df.count()
        rec["raw_stats"] = stats
        rec["raw_consumed"] = raw_sources[day]
        rec["seconds"]["raw_read_parse_select"] = round(time.time() - t1, 1)

        t2 = time.time()
        silver_only = silver.select(*KEY).exceptAll(raw_df)
        raw_only = raw_df.exceptAll(silver.select(*KEY))

        def split(frame):
            row = frame.agg(F.count(F.lit(1)).alias("n"),
                            F.count(F.when(F.col("lat").isNotNull(), 1)).alias("positioned")).first()
            return {"rows": int(row["n"]), "positioned": int(row["positioned"]),
                    "unpositioned": int(row["n"]) - int(row["positioned"])}
        rec["silver_only"], rec["raw_only"] = split(silver_only), split(raw_only)
        rec["seconds"]["compare"] = round(time.time() - t2, 1)
        parsed.unpersist()

        c = rec["checks"]
        c["source_sha256_matches"] = (silver_sources == {day: source_sha256}
                                      and raw_sources[day]["sha256"] == source_sha256)
        c["source_snapshot_matches"] = snapshots == [source_snapshot]
        c["table_holds_only_this_day"] = rec["table_rows"] == rec["table_rows_on_day"]
        c["raw_rows_all_usable"] = (stats["rows_invalid_mmsi"] == 0 and stats["rows_invalid_time"] == 0
                                    and stats["rows_outside_source_date"] == 0)
        c["focal_vessels_equal"] = rec["silver_focal_vessels"] == stats["focal_vessels"]
        c["receipts_identical"] = rec["silver_only"]["rows"] == 0 and rec["raw_only"]["rows"] == 0
        rec["status"] = "passed" if all(v is True for v in c.values()) else "differences"
    except Exception as exc:  # any failure, including a contract violation, is the record's verdict
        rec["status"] = "failed"
        rec["error"] = f"{type(exc).__name__}: {str(exc).splitlines()[0][:500]}"
    finally:
        rec["seconds"]["total"] = round(sum(v for k, v in rec["seconds"].items() if k != "total"), 1)
    return rec


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--heard-at", required=True, help="published heard_at Parquet directory")
    p.add_argument("--raw", required=True, help="the same day's NOAA ais-YYYY-MM-DD.csv.zst (URI)")
    p.add_argument("--day", required=True)
    p.add_argument("--source-sha256", required=True)
    p.add_argument("--source-snapshot", required=True)
    p.add_argument("--out", required=True, help="aggregate JSON record to write")
    args = p.parse_args(argv)
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName(f"gs06-q1-silver-real-check-{args.day}")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        rec = run(spark, heard_at=args.heard_at, raw=args.raw, day=args.day,
                  source_sha256=args.source_sha256, source_snapshot=args.source_snapshot)
        with open(args.out, "w") as f:  # written for passed, differences and failed alike
            json.dump(rec, f, indent=1, sort_keys=True)
            f.write("\n")
        print("Q1_SILVER_REAL_CHECK=" + json.dumps(rec, sort_keys=True), flush=True)
    finally:
        spark.stop()
    return 0 if rec["status"] == "passed" else 3


if __name__ == "__main__":
    sys.exit(main())
