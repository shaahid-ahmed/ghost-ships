#!/usr/bin/env python3
"""GS-06 real-data parity: re-run a finished oracle pilot on Spark and compare every event.

    python3 scripts/q1_spark_parity.py --run data/gold/q1_pilot/run-20261128T165328Z

Needs pyspark (requirements-dev.lock) and Java 11. Re-verifies the run's source files (size,
SHA-256, full decode) and refuses to compare if any hash, the detector version or the config
hash differs from the oracle run. Receipts are loaded with the same q1_pilot reader, then the
Spark detector (coverage_gaps_spark) runs locally. Spark events go to the git-ignored run
directory as spark_events.jsonl; spark_parity.json records counts, the first differences (if
any) and timings. Exit status 0 only if every event is identical.
"""
from __future__ import annotations

import argparse
import json
import os
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.detectors import coverage_gaps as cg  # noqa: E402
from ghost_ships.detectors import q1_pilot as q1  # noqa: E402
from ghost_ships.ingest import download as dl  # noqa: E402


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--run", required=True, metavar="RUN_DIR", help="finished q1_pilot_run.py run directory")
    ap.add_argument("--raw-dir", default=str(ROOT / "data/raw"))
    ap.add_argument("--master", default="local[*]")
    ap.add_argument("--partitions", type=int, default=16, help="spark.sql.shuffle.partitions")
    ap.add_argument("--distance", default="builtin", choices=("builtin", "udf"))
    args = ap.parse_args(argv)

    run_dir = pathlib.Path(args.run)
    summary = json.loads((run_dir / "summary.json").read_text())
    cfg = q1.load_thresholds(ROOT / "configs/config.yaml")
    chash = cg.config_hash(cg._params(cfg))
    if summary["detector_version"] != cg.DETECTOR_VERSION or summary["config_hash"] != chash:
        print(f"run used detector {summary['detector_version']} / config {summary['config_hash']}, "
              f"current is {cg.DETECTOR_VERSION} / {chash}: re-run q1_pilot_run.py first", file=sys.stderr)
        return 2
    scope = summary["scope"]
    eval_day, baseline = scope["eval_date"], scope["baseline_dates"]
    raw = pathlib.Path(args.raw_dir)
    print(f"re-verifying {len(baseline) + 1} source files...", flush=True)
    rep = dl.reconcile(baseline + [eval_day], dl.read_manifest(raw / "_manifest.jsonl"), raw_dir=raw)
    hashes = {d: rep["validation"][d]["sha256"] for d in rep["complete"]}
    if hashes != summary["input"]["source_sha256"]:
        print("source files differ from the oracle run; refusing to compare", file=sys.stderr)
        return 2
    snapshot = q1.source_snapshot_id(hashes)
    assert snapshot == summary["source_snapshot"]

    reg = scope["region"]
    region = q1.Region(reg["name"], reg["south"], reg["west"], reg["north"], reg["east"], reg["margin_km"])
    t0 = time.time()
    stats: dict = {}
    receipts = q1.load_receipts(raw / dl.file_name(eval_day), [raw / dl.file_name(d) for d in baseline],
                                region, stats)
    load_s = time.time() - t0
    if len(receipts) != summary["receipts_loaded"]:
        print(f"loaded {len(receipts)} receipts, oracle run had {summary['receipts_loaded']}", file=sys.stderr)
        return 2
    days = sorted({eval_day, *baseline})
    window_start = q1.epoch(days[0] + " 00:00:00")
    window_end = q1.epoch(eval_day + " 00:00:00") + 86400
    available = set(scope["available_days"])

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)  # workers = driver interpreter
    # Spark workers are separate processes: they need the project on PYTHONPATH, not just sys.path
    os.environ["PYTHONPATH"] = os.pathsep.join(
        p for p in (str(ROOT / "src"), os.environ.get("PYTHONPATH", "")) if p)
    from pyspark.sql import SparkSession
    from ghost_ships.detectors import coverage_gaps_spark as cgs

    spark = (SparkSession.builder.master(args.master).appName("gs06-real-parity")
             .config("spark.sql.session.timeZone", "UTC").config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.shuffle.partitions", str(args.partitions))
             .config("spark.driver.memory", "4g").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        t1 = time.time()
        df = cgs.receipts_frame(spark, receipts).repartition(args.partitions, "mmsi").cache()
        n_rows = df.count()
        frame_s = time.time() - t1
        t2 = time.time()
        got = cgs.collect_events(cgs.detect_spark(spark, df, cfg, window_start=window_start, window_end=window_end,
                                                  available_days=available, source_snapshot=snapshot,
                                                  distance=args.distance))
        spark_s = time.time() - t2
        version = spark.version
    finally:
        spark.stop()

    want = sorted((json.loads(l) for l in (run_dir / "events.jsonl").read_text().splitlines() if l.strip()),
                  key=cg.event_sort_key)
    key = lambda e: e["event_id"] or e["alert_id"]
    got_by, want_by = {key(e): e for e in got}, {key(e): e for e in want}
    only_oracle = sorted(set(want_by) - set(got_by))
    only_spark = sorted(set(got_by) - set(want_by))
    differ = sorted(k for k in set(want_by) & set(got_by) if want_by[k] != got_by[k])
    with open(run_dir / "spark_events.jsonl", "w") as fh:  # git-ignored: vessel identifiers
        for e in got:
            fh.write(json.dumps(e, sort_keys=True) + "\n")
    report = {
        "oracle_run": run_dir.name, "spark_version": version, "master": args.master,
        "shuffle_partitions": args.partitions, "distance": args.distance,
        "detector_version": cg.DETECTOR_VERSION, "config_hash": chash, "source_snapshot": snapshot,
        "receipts": n_rows, "oracle_events": len(want), "spark_events": len(got),
        "identical": got == want, "only_in_oracle": len(only_oracle), "only_in_spark": len(only_spark),
        "field_differences": len(differ), "first_difference_ids": (only_oracle + only_spark + differ)[:5],
        "spark_final_by_coverage": q1.summarize(got, region, eval_day)["final_by_coverage"],
        "seconds": {"load_receipts_python": round(load_s, 1), "build_frame": round(frame_s, 1),
                    "spark_detect_and_collect": round(spark_s, 1)},
    }
    (run_dir / "spark_parity.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["identical"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
