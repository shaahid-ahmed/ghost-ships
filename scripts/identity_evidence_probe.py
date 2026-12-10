#!/usr/bin/env python3
"""GS-08 bounded real-data probe: identity/position evidence over a raw-file *prefix*.

    python3 scripts/identity_evidence_probe.py --date 2024-01-01 --max-rows 200000

Streams the first ``--max-rows`` data rows of data/raw/ais-<date>.csv.zst through the GS-05
row adapter and bounded ``project_evidence``, then runs the GS-08 checks with configs/config.yaml
values. The archive SHA-256 is recomputed and must equal the latest validated GS-02 manifest
entry for that day. This is a **prefix probe**, not a full-day or lake run: tracks that continue
past the prefix are cut, and the snapshot is the archive digest, not a verified input set
(``source_snapshot_verified: false``). Prints aggregate counts only, never MMSIs or names.
"""
from __future__ import annotations

import argparse
import io
import itertools
import json
import pathlib
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.detectors.identity_evidence import (  # noqa: E402
    check_identity_evidence, params_from_config, static_identity_report)
from ghost_ships.detectors.q1_pilot import load_thresholds  # noqa: E402
from ghost_ships.ingest.download import sha256_of  # noqa: E402
from ghost_ships.lake.bronze import iter_evidence  # noqa: E402
from ghost_ships.lake.views import project_evidence  # noqa: E402


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--date", default="2024-01-01")
    ap.add_argument("--max-rows", type=int, default=200_000)
    ap.add_argument("--raw-dir", default=str(ROOT / "data/raw"))
    ap.add_argument("--spark-parity", action="store_true",
                    help="also run the prefix through the Spark path (local mode) and exit 1 "
                         "unless its result equals the reference exactly")
    ap.add_argument("--spark-partitions", type=int, default=8)
    args = ap.parse_args(argv)
    if args.max_rows < 1:
        ap.error("--max-rows must be positive")
    raw = pathlib.Path(args.raw_dir)
    archive = raw / f"ais-{args.date}.csv.zst"
    entries = [json.loads(line) for line in (raw / "_manifest.jsonl").read_text().splitlines()
               if line.strip()]
    latest = [e for e in entries if e.get("date") == args.date]
    if (not latest or latest[-1].get("status") != "complete" or
            (latest[-1].get("validation") or {}).get("status") != "validated"):
        print(f"BLOCKED: no validated GS-02 manifest entry for {args.date}", file=sys.stderr)
        return 2
    digest = sha256_of(archive)
    if digest != latest[-1].get("sha256"):
        print("BLOCKED: archive SHA-256 differs from the latest manifest entry", file=sys.stderr)
        return 2

    cfg = load_thresholds(ROOT / "configs/config.yaml")
    params = params_from_config(cfg)
    proc = subprocess.Popen(["zstd", "-dc", str(archive)], stdout=subprocess.PIPE)
    try:
        stream = io.TextIOWrapper(proc.stdout, encoding="utf-8", newline="")
        records = list(itertools.islice(
            iter_evidence(stream, source_date=args.date, source_sha256=digest), args.max_rows))
    finally:
        proc.kill()
        proc.wait()
    projected = project_evidence(records, source_date=args.date, source_sha256=digest,
                                 source_file=archive.name, source_snapshot=digest,
                                 max_records=args.max_rows)
    result = check_identity_evidence(projected["positions"], params,
                                     max_records=args.max_rows)
    static = static_identity_report(projected["bronze"],
                                    churn_enabled=bool(cfg.get("identity_churn_enabled", False)),
                                    churn_max_identities=int(cfg.get("name_change_max_per_year", 5)))
    times = [r["event_time_utc"] for r in projected["positions"]]
    multi = [len(v["vessel_name"]["original_values"]) for v in static["vessels"].values()]
    summary = {
        "probe": "gs08_prefix", "date": args.date, "source_sha256": digest,
        "source_snapshot_verified": False, "max_rows": args.max_rows,
        "rows_read": len(records), "projection_counts": projected["counts"],
        "position_time_span_utc": [min(times), max(times)] if times else None,
        "identity_counts": result["counts"], "params": result["params"],
        "static_identity": {
            "mmsis": len(static["vessels"]),
            "mmsis_with_more_than_one_original_name": sum(n > 1 for n in multi),
            "churn_status": sorted({v["churn_status"] for v in static["vessels"].values()})},
    }
    if args.spark_parity:
        import os
        import time
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        from pyspark.sql import SparkSession
        from ghost_ships.detectors import identity_evidence_spark as ies
        spark = (SparkSession.builder.master("local[2]").appName("gs08-prefix-parity")
                 .config("spark.ui.enabled", "false")
                 .config("spark.sql.session.timeZone", "UTC")
                 .config("spark.ui.showConsoleProgress", "false").getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        try:
            started = time.monotonic()
            spark_result = ies.check_identity_evidence_spark(
                ies.positions_frame(spark, projected["positions"], max_rows=args.max_rows), params,
                max_records_per_mmsi=args.max_rows, num_partitions=args.spark_partitions)
            seconds = round(time.monotonic() - started, 1)
        finally:
            spark.stop()
        summary["spark_parity"] = {"identical": spark_result == result,
                                   "partitions": args.spark_partitions,
                                   "master": "local[2]", "spark_seconds": seconds}
    print(json.dumps(summary, indent=2, sort_keys=True))
    if args.spark_parity and not summary["spark_parity"]["identical"]:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
