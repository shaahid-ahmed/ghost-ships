#!/usr/bin/env python3
"""Coverage grid on a real source day: MapReduce scripts vs Spark vs the oracle, every cell.

    python3 scripts/coverage_grid_parity.py --date 2024-02-05
    python3 scripts/coverage_grid_parity.py --date 2024-02-05 --hadoop-output grid_hadoop.tsv

Re-verifies the day's file (size, SHA-256, full decode) against the ingest manifest, decodes it
once, refuses a day whose CSV records span several lines (Hadoop/Spark read lines), then runs:
the oracle (logical CSV records, GS-05 reader), the Hadoop Streaming scripts through the local
runner (several splits, combiners, several reducers) and Spark local mode (needs
requirements-dev.lock and Java 11/17). With --hadoop-output it also checks a grid produced by
the real cluster run (scripts/run_coverage_grid_hadoop.sh). The full grid goes to the
git-ignored data/gold/coverage_grid/<run>/; the aggregate report (no vessel identifiers) to
docs/coverage_grid_parity.json. Exit status 0 only if every compared grid is identical.
"""
from __future__ import annotations

import argparse
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.detectors import coverage_grid as g  # noqa: E402
from ghost_ships.detectors import coverage_grid_local as mr  # noqa: E402
from ghost_ships.detectors.q1_pilot import load_thresholds  # noqa: E402
from ghost_ships.ingest import download as dl  # noqa: E402


def read_tsv(path) -> dict:
    """Strict: a duplicate, malformed or non-positive row fails instead of being collapsed."""
    with open(path) as fh:
        return g.read_grid(fh)


def diff(a: dict, b: dict) -> dict:
    keys = set(a) | set(b)
    bad = [k for k in keys if a.get(k) != b.get(k)]
    return {"identical": not bad, "cells_only_left": sum(k not in b for k in keys),
            "cells_only_right": sum(k not in a for k in keys),
            "count_differences": sum(k in a and k in b and a[k] != b[k] for k in keys)}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--date", default="2024-02-05")
    ap.add_argument("--raw-dir", default=str(ROOT / "data/raw"))
    ap.add_argument("--splits", type=int, default=8)
    ap.add_argument("--reducers", type=int, default=4)
    ap.add_argument("--no-spark", action="store_true", help="skip Spark (no pyspark/Java here)")
    ap.add_argument("--master", default="local[2]",
                    help="Spark master; few local cores, because every line crosses the JVM/Python socket "
                         "and macOS runs out of socket buffers (ENOBUFS) with local[*] on a full day")
    ap.add_argument("--hadoop-output", help="TSV fetched from the cluster run (hdfs dfs -cat .../job2/part-*)")
    args = ap.parse_args(argv)

    cfg = load_thresholds(ROOT / "configs/config.yaml")
    cell, bins = cfg["coverage_grid_cell_deg"], cfg["coverage_bin_minutes"]
    raw = pathlib.Path(args.raw_dir)
    print(f"re-verifying {args.date} (size, SHA-256, full decode)...", flush=True)
    rep = dl.reconcile([args.date], dl.read_manifest(raw / "_manifest.jsonl"), raw_dir=raw)
    if args.date not in rep["complete"]:
        print(f"{args.date} is not verified: {rep['errors'].get(args.date, 'missing')}", file=sys.stderr)
        return 2
    sha = rep["validation"][args.date]["sha256"]
    report = {"date": args.date, "source_sha256": sha, "cell_deg": cell, "bin_minutes": bins,
              "splits": args.splits, "reducers": args.reducers, "seconds": {}}
    with tempfile.TemporaryDirectory(dir=ROOT / "data") as d:
        plain = pathlib.Path(d) / f"ais-{args.date}.csv"
        t = time.time()
        with open(plain, "wb") as fh:
            subprocess.run(["zstd", "-q", "-d", "-c", "--", str(raw / dl.file_name(args.date))], stdout=fh, check=True)
        report["seconds"]["decode"] = round(time.time() - t, 1)
        with open(plain, encoding="utf-8", errors="strict", newline="") as fh:
            report["line_framing"] = g.require_line_framed(fh, plain.name)  # MapReduce/Spark read lines

        t = time.time()
        with open(plain, encoding="utf-8", errors="strict", newline="") as fh:
            want, outcomes = g.oracle([(plain.name, fh)], cell, bins)  # logical CSV records
        report["seconds"]["oracle"] = round(time.time() - t, 1)
        print(f"oracle: {len(want):,} cell-bins", flush=True)

        t = time.time()
        got_mr, counters = mr.run([plain], cell, bins, splits=args.splits, reducers=args.reducers, workdir=d)
        report["seconds"]["mapreduce_local"] = round(time.time() - t, 1)
        print(f"mapreduce (local runner): {len(got_mr):,} cell-bins", flush=True)
        comparisons = {"mapreduce_local_vs_oracle": diff(got_mr, want)}
        mapper_outcomes = {k: counters.get(k, 0) for k in g.OUTCOMES}
        comparisons["mapper_counters_vs_oracle_outcomes"] = {"identical": mapper_outcomes == outcomes}

        if not args.no_spark:
            os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
            os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
            os.environ["PYTHONPATH"] = os.pathsep.join(p for p in (str(ROOT / "src"), os.environ.get("PYTHONPATH", "")) if p)
            from pyspark.sql import SparkSession
            from ghost_ships.detectors import coverage_grid_spark as gs
            spark = (SparkSession.builder.master(args.master).appName("coverage-grid-real-parity")
                     .config("spark.ui.showConsoleProgress", "false").config("spark.sql.session.timeZone", "UTC")
                     .config("spark.driver.memory", "4g").getOrCreate())
            spark.sparkContext.setLogLevel("ERROR")
            try:
                t = time.time()
                cells, outs = gs.grid(spark, [plain], cell, bins)
                got_spark = gs.collect_grid(cells)
                spark_outcomes = {r["outcome"]: r["rows"] for r in outs.collect()}
                report["seconds"]["spark_local"] = round(time.time() - t, 1)
                report["spark_version"] = spark.version
                report["spark_master"] = args.master
            finally:
                spark.stop()
            comparisons["spark_vs_oracle"] = diff(got_spark, want)
            comparisons["spark_outcomes_vs_oracle"] = {
                "identical": spark_outcomes == {k: v for k, v in outcomes.items() if v}}
            print(f"spark: {len(got_spark):,} cell-bins", flush=True)

    if args.hadoop_output:
        comparisons["hadoop_cluster_vs_oracle"] = diff(read_tsv(args.hadoop_output), want)
    report |= {"rows": outcomes, "rows_read": sum(outcomes.values()), "cell_bins": len(want),
               "cells": len({k[:2] for k in want}), "max_vessels_in_a_cell_bin": max(want.values(), default=0),
               "vessel_cell_bins": sum(want.values()), "comparisons": comparisons,
               "identical": all(c["identical"] for c in comparisons.values())}
    out_dir = ROOT / "data/gold/coverage_grid" / time.strftime("run-%Y%m%dT%H%M%SZ", time.gmtime())
    out_dir.mkdir(parents=True, exist_ok=False)
    with open(out_dir / "grid.tsv", "w") as fh:  # git-ignored full grid (aggregate counts, no MMSIs)
        for k in sorted(want):
            fh.write(f"{k[0]}\t{k[1]}\t{k[2]}\t{want[k]}\n")
    (ROOT / "docs/coverage_grid_parity.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["identical"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
