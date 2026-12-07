#!/usr/bin/env python3
"""GS-06 Q1 detector on Spark/YARN: a whole pilot run from raw daily files on HDFS.

    spark-submit --master yarn --deploy-mode client --py-files ghost_ships.zip \\
      q1_spark_yarn.py --spec q1_spec.json --input hdfs://NN/user/YOU/.../raw \\
      --output hdfs://NN/user/YOU/.../out --summary q1-yarn-summary.json

The spec (written by scripts/q1_yarn_parity.py spec) fixes the evaluation and baseline days,
region, available days, source hashes, thresholds and detector version of a finished oracle run.
This job reads the raw files with Spark (ghost_ships.detectors.q1_spark_input: parsing and
selection run on the executors), runs coverage_gaps_spark.detect_spark, writes one JSON event per
line to OUTPUT/events, and writes an aggregate summary (no vessel identifiers) on the driver.
It refuses to start if the packaged detector version, the spec's config hash or its source
snapshot do not check out, and never overwrites an existing output. Compare with the oracle on a
laptop: scripts/q1_yarn_parity.py compare.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
if (ROOT / "src" / "ghost_ships").is_dir():  # repository checkout (local runs and tests)
    sys.path.insert(0, str(ROOT / "src"))
    os.environ["PYTHONPATH"] = os.pathsep.join(
        p for p in (str(ROOT / "src"), os.environ.get("PYTHONPATH", "")) if p)
from ghost_ships.detectors import coverage_gaps as cg  # noqa: E402  (cluster: from --py-files)
from ghost_ships.detectors import q1_pilot as q1  # noqa: E402


def check_spec(spec: dict) -> None:
    """Refuse a spec that does not match the packaged code or does not hash to itself."""
    if spec.get("detector_version") != cg.DETECTOR_VERSION:
        raise ValueError(f"spec is for detector {spec.get('detector_version')}, "
                         f"packaged code is {cg.DETECTOR_VERSION}")
    if cg.config_hash(cg._params(spec["config"])) != spec["config_hash"]:
        raise ValueError("spec config does not match its config_hash")
    if q1.source_snapshot_id(spec["source_sha256"]) != spec["source_snapshot"]:
        raise ValueError("spec source hashes do not match its source_snapshot")
    days = [spec["eval_date"], *spec["baseline_dates"]]
    if sorted(spec["source_sha256"]) != sorted(days):
        raise ValueError("spec must carry exactly one source hash per evaluation/baseline day")


def window(spec: dict) -> tuple[int, int]:
    """Same window as q1_pilot.run: first input day 00:00 to the end of the evaluation day."""
    days = sorted({spec["eval_date"], *spec["baseline_dates"]})
    return q1.epoch(days[0] + " 00:00:00"), q1.epoch(spec["eval_date"] + " 00:00:00") + 86400


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--spec", required=True)
    ap.add_argument("--input", required=True, help="directory holding one daily file per spec day")
    ap.add_argument("--suffix", default=".csv.zst", choices=(".csv.zst", ".csv"),
                    help="daily file suffix in --input (.csv if the runner uploaded decompressed days)")
    ap.add_argument("--output", required=True, help="new directory for events (must not exist)")
    ap.add_argument("--summary", required=True, help="local path for the aggregate run summary")
    ap.add_argument("--master", default=None, help="leave unset under spark-submit; e.g. local[2] for tests")
    ap.add_argument("--partitions", type=int, default=64, help="spark.sql.shuffle.partitions")
    args = ap.parse_args(argv)

    spec_bytes = pathlib.Path(args.spec).read_bytes()
    spec = json.loads(spec_bytes)
    check_spec(spec)
    cfg = spec["config"]
    reg = spec["region"]
    region = q1.Region(reg["name"], reg["south"], reg["west"], reg["north"], reg["east"], reg["margin_km"])
    eval_day, baseline = spec["eval_date"], list(spec["baseline_dates"])
    paths = [f"{args.input.rstrip('/')}/ais-{d}{args.suffix}" for d in sorted([eval_day, *baseline])]
    window_start, window_end = window(spec)

    from pyspark.sql import SparkSession
    from ghost_ships.detectors import coverage_gaps_spark as cgs
    from ghost_ships.detectors import q1_spark_input as qsi

    builder = SparkSession.builder.appName("ghost-ships GS-06 Q1 detector (pilot on raw days)")
    if args.master:
        builder = builder.master(args.master)
    spark = (builder.config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", str(args.partitions)).getOrCreate())
    sc = spark.sparkContext
    sc.setLogLevel("WARN")
    try:
        t0 = time.time()
        receipts, stats, parsed = qsi.load_receipts_spark(spark, paths, region, eval_day, baseline)
        df = receipts.repartition(args.partitions, "mmsi").cache()
        n_receipts = df.count()
        input_partitions = parsed.rdd.getNumPartitions()
        parsed.unpersist()
        read_s = time.time() - t0

        t1 = time.time()
        events = cgs.detect_spark(spark, df, cfg, window_start=window_start, window_end=window_end,
                                  available_days=set(spec["available_days"]),
                                  source_snapshot=spec["source_snapshot"]).cache()
        events.select("event").write.text(f"{args.output.rstrip('/')}/events")  # fails if it exists
        by = {}
        for r in events.groupBy("status", "coverage_status").count().collect():
            by[f"{r['status']}/{r['coverage_status']}"] = int(r["count"])
        detect_s = time.time() - t1
        conf = sc.getConf()
        summary = {
            "scope": "GS-06 Q1 pilot re-run on Spark from raw daily files: one evaluation day, one region",
            "oracle_run": spec.get("oracle_run"), "spec_sha256": hashlib.sha256(spec_bytes).hexdigest(),
            "application_id": sc.applicationId, "master": sc.master, "spark_version": spark.version,
            "python": sys.version.split()[0],
            "deploy_mode": conf.get("spark.submit.deployMode", None),
            "executors": {k: conf.get(f"spark.{k}", None) for k in (
                "executor.instances", "executor.cores", "executor.memory", "dynamicAllocation.enabled")},
            "default_parallelism": sc.defaultParallelism, "shuffle_partitions": args.partitions,
            "input": {"paths": paths, "input_partitions": input_partitions},
            "detector_version": cg.DETECTOR_VERSION, "config_hash": spec["config_hash"],
            "source_snapshot": spec["source_snapshot"], "window": [window_start, window_end],
            "stats": stats, "receipts": n_receipts,
            "events_total": sum(by.values()), "events_by_status_coverage": dict(sorted(by.items())),
            "events_output": f"{args.output.rstrip('/')}/events",
            "seconds": {"read_parse_select": round(read_s, 1), "detect_and_write": round(detect_s, 1)},
        }
    finally:
        spark.stop()
    pathlib.Path(args.summary).write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
