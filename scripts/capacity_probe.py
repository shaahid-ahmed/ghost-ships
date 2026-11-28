#!/usr/bin/env python3
"""GS-13 bounded cluster probe: raw 17-string CSV -> Parquet, NOT GS-05 typed bronze.

Run under spark-submit on YARN with a verified, user-owned HDFS source. It never
publishes gold or approves annual capacity. Output must be a new unique path.
"""
from __future__ import annotations

import argparse
import json
import posixpath
import re
import time
from urllib.parse import urlsplit

from ghost_ships.ingest.validation import HEADER


SHA = re.compile(r"[0-9a-f]{64}\Z")


def _uri(uri: str):
    parts = urlsplit(uri)
    if parts.scheme != "hdfs" or not parts.netloc or parts.query or parts.fragment:
        raise ValueError("fully qualified hdfs://authority URI required")
    if any(bit in ("", ".", "..") for bit in parts.path.split("/")[1:]):
        raise ValueError("HDFS path must not contain empty/traversal components")
    if posixpath.normpath(parts.path) != parts.path:
        raise ValueError("HDFS path is not normalized")
    return parts


def validate_paths(root: str, source: str, output: str, expected_rows: int,
                   source_sha256: str) -> None:
    base = _uri(root)
    if not re.fullmatch(r"/user/[^/]+/ghost-ships/capacity/[A-Za-z0-9_-]+", base.path):
        raise ValueError("capacity root must be a unique namespace under the HDFS user home")
    for uri in (source, output):
        parts = _uri(uri)
        if parts.netloc != base.netloc or not parts.path.startswith(base.path + "/"):
            raise ValueError("source and output must remain under the same capacity run root")
    if source == output or source.startswith(output + "/") or output.startswith(source + "/"):
        raise ValueError("input and output must be disjoint")
    if type(expected_rows) is not int or expected_rows < 1:
        raise ValueError("expected_rows must be a positive integer")
    if not SHA.fullmatch(source_sha256):
        raise ValueError("source_sha256 must be a verified lowercase SHA-256")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True)
    parser.add_argument("--source", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--expected-rows", required=True, type=int)
    parser.add_argument("--source-sha256", required=True)
    parser.add_argument("--evidence", required=True)
    args = parser.parse_args(argv)
    validate_paths(args.root, args.source, args.output, args.expected_rows, args.source_sha256)

    from pyspark.sql import SparkSession
    from pyspark.sql.types import StructField, StringType, StructType
    from pyspark.sql.functions import col

    spark = SparkSession.builder.appName("ghost-ships-gs13-raw-parquet-probe").getOrCreate()
    started = time.monotonic()
    try:
        sc = spark.sparkContext
        jvm = sc._jvm
        fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(args.output), sc._jsc.hadoopConfiguration())
        dest = jvm.org.apache.hadoop.fs.Path(args.output)
        if fs.exists(dest):
            raise FileExistsError("probe output exists; preserve earlier evidence and use a new run root")
        # Validate the *physical* source header before Spark's header=true drops it.
        header = sc.textFile(args.source, minPartitions=1).first()
        if header.strip("\r") != ",".join(HEADER):
            raise ValueError("source CSV header differs from frozen 2024 physical schema")
        schema = StructType([StructField(name, StringType(), True) for name in HEADER])
        frame = spark.read.schema(schema).option("header", "true").option("mode", "FAILFAST").csv(args.source)
        input_rows = frame.count()
        if input_rows != args.expected_rows:
            raise ValueError(f"CSV row count {input_rows} differs from expected {args.expected_rows}; no output published")
        frame.write.mode("errorifexists").option("compression", "zstd").parquet(args.output)
        output_rows = spark.read.parquet(args.output).count()
        if output_rows != input_rows:
            raise ValueError(f"Parquet row count {output_rows} differs from input {input_rows}")
        files = [entry for entry in fs.listStatus(dest) if entry.isFile() and entry.getPath().getName().startswith("part-")]
        content = fs.getContentSummary(dest)
        report = {"kind": "raw-string Parquet capacity probe; NOT typed bronze or annual approval",
                  "source": args.source, "source_sha256": args.source_sha256,
                  "source_rows": input_rows, "parquet_rows": output_rows,
                  "schema": "17 raw source columns as strings; no QC/receipts/silver/gold",
                  "output": args.output, "parquet_logical_bytes": content.getLength(),
                  "parquet_physical_bytes": content.getSpaceConsumed(),
                  "part_files": len(files), "replications": sorted(set(entry.getReplication() for entry in files)),
                  "seconds": round(time.monotonic() - started, 2),
                  "spark_version": spark.version, "application_id": sc.applicationId}
        with open(args.evidence, "x", encoding="utf-8") as fh:
            json.dump(report, fh, sort_keys=True, indent=2)
            fh.write("\n")
        print(json.dumps(report, sort_keys=True))
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
