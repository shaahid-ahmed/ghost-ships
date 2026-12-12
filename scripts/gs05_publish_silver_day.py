#!/usr/bin/env python3
"""Bounded on-cluster END-TO-END publish of the real GS-05 silver day (issue #6).

Takes the real one-day silver generation already on HDFS (the YARN output
`silver-runs/<ts>/{heard_at,positions}`, 7,292,731 rows each), stages a copy,
and publishes+selects it as an immutable generation through the ACTUAL
`ghost_ships.lake.hdfs_publication` protocol driven by the real
`ghost_ships.lake.hdfs_backend.HdfsBackend` against the live namenode. It then
reads the SELECTED generation back with Spark and asserts the exact row counts
and the frozen 15-column schema on both branches.

This is the "last mile": it turns the proven publication components into a real
selected-snapshot HDFS lake for one day. It is NOT an AIS analysis, a benchmark,
a full-year run, or GS-13 capacity approval; it makes no claim about any vessel.
It writes only under the caller's OWN HDFS home.

  spark-submit --master "local[1]" --deploy-mode client \
    gs05_publish_silver_day.py --src <src> --authority hdfs://nyu-dataproc-m \
      --silver-run hdfs:///user/<you>/ghost-ships/silver-runs/<ts> \
      --root       hdfs:///user/<you>/ghost-ships/silver-lake \
      --generation silver-2024-01-02 \
      --source-snapshot <64-hex>
"""
import argparse
import hashlib
import json
import sys


EXPECTED_ROWS = 7_292_731
POSITIONS_SCHEMA = (
    ("date", "string"), ("source_date", "string"), ("source_file", "string"),
    ("source_sha256", "string"), ("source_row_key", "string"), ("source_snapshot", "string"),
    ("schema_version", "string"), ("mmsi", "string"), ("event_time_utc", "timestamp"),
    ("longitude", "double"), ("latitude", "double"), ("sog_knots", "double"),
    ("qc_flags", "array<string>"), ("same_time_conflict", "boolean"),
    ("duplicate_multiplicity", "bigint"),
)


def create_new_root(backend, ops, root):
    """No-clobber publication namespace; never delete a selected lake on retry."""
    if backend.exists(root):
        raise FileExistsError(f"publication root already exists: {root}")
    ops.mkdir(ops.path(root))
    ops.mkdir(ops.path(root + "/staging"))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--src", required=True)
    p.add_argument("--authority", required=True, help="e.g. hdfs://nyu-dataproc-m")
    p.add_argument("--silver-run", required=True, help="real silver dir with heard_at/ and positions/")
    p.add_argument("--root", required=True, help="publication root under caller home")
    p.add_argument("--generation", required=True)
    p.add_argument("--source-snapshot", required=True)
    args = p.parse_args()
    sys.path.insert(0, args.src)

    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("gs05-publish-silver-day").getOrCreate()
    jvm = spark.sparkContext._jvm
    Path = jvm.org.apache.hadoop.fs.Path
    conf = spark._jsc.hadoopConfiguration()
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(args.authority), conf)

    ev = {"scope": "real one-day silver generation; end-to-end publish+select+read-back "
                    "under caller home; not AIS analysis, benchmark, full-year run or capacity approval",
          "generation": args.generation, "source_snapshot": args.source_snapshot}
    expected_snapshot = args.source_snapshot

    def manifest_digest(uri):
        """Deterministic content-bound digest: sorted (relpath, len, HDFS checksum)."""
        base = uri if uri.endswith("/") else uri + "/"
        entries = []
        it = fs.listFiles(Path(uri), True)
        while it.hasNext():
            st = it.next()
            full = st.getPath().toString()
            rel = full[full.index(base) + len(base):] if base in full else full
            cks = fs.getFileChecksum(st.getPath())
            entries.append([rel, int(st.getLen()), (cks.toString() if cks is not None else "none")])
        entries.sort()
        blob = json.dumps(entries, separators=(",", ":")).encode()
        return hashlib.sha256(blob).hexdigest(), len(entries)

    def verify(uri, source_snapshot):
        if source_snapshot != expected_snapshot:
            raise ValueError("remote source binding differs from declared snapshot")
        digest, _ = manifest_digest(uri)  # re-read every time; never trust a cached path
        return digest

    try:
        from ghost_ships.lake.hdfs_publication import publish_hdfs_snapshot, read_hdfs_selected
        from ghost_ships.lake.hdfs_backend import HdfsBackend

        backend = HdfsBackend.from_spark(spark)
        ops = backend._ops

        def qualify(uri):
            """Always return authority-qualified URI (hdfs:///x and bare paths lack authority)."""
            rest = uri.split("://", 1)[1] if "://" in uri else uri
            if rest.startswith("/"):
                path = rest
            elif "/" in rest:
                path = "/" + rest.split("/", 1)[1]
            else:
                path = "/" + rest
            return args.authority + path

        root = qualify(args.root).rstrip("/")
        staged = root + "/staging/" + args.generation
        ev["root"] = root

        # Never remove or reuse an existing selected lake. A rerun must fail
        # before touching data; choose a new root after inspecting any old one.
        create_new_root(backend, ops, root)

        # stage an immutable COPY of the real silver run (original run left intact)
        src_run = qualify(args.silver_run)
        FileUtil = jvm.org.apache.hadoop.fs.FileUtil
        copied = FileUtil.copy(fs, Path(src_run), fs, Path(staged), False, True, conf)
        ev["staged_copy_ok"] = bool(copied) and backend.exists(staged + "/positions") and backend.exists(staged + "/heard_at")

        staged_digest, staged_files = manifest_digest(staged)
        ev["staged_manifest_sha256"] = staged_digest
        ev["staged_file_count"] = staged_files

        # publish + atomically select through the REAL protocol + backend
        item = publish_hdfs_snapshot(backend, staged, root, args.generation,
                                     source_snapshot=expected_snapshot, verify_generation=verify)
        ev["published_item"] = item
        ev["selected_matches"] = read_hdfs_selected(backend, root, verify) == item
        ev["staging_consumed"] = not backend.exists(staged)
        gen_dir = root + "/generations/" + args.generation
        ev["generation_present"] = backend.exists(gen_dir + "/positions") and backend.exists(gen_dir + "/heard_at")
        # digest stable across the cross-dir rename (bytes unchanged)
        ev["digest_stable_through_rename"] = item["manifest_sha256"] == staged_digest

        # read the SELECTED generation back with Spark; exact counts + frozen schema
        pos = spark.read.parquet(gen_dir + "/positions")
        heard = spark.read.parquet(gen_dir + "/heard_at")
        pos_schema = tuple((f.name, f.dataType.simpleString()) for f in pos.schema)
        ev["positions_rows"] = pos.count()
        ev["heard_at_rows"] = heard.count()
        ev["positions_rows_ok"] = ev["positions_rows"] == EXPECTED_ROWS
        ev["heard_at_rows_ok"] = ev["heard_at_rows"] == EXPECTED_ROWS
        ev["positions_schema_ok"] = pos_schema == POSITIONS_SCHEMA
        ev["positions_schema"] = [list(c) for c in pos_schema]

        checks = ("staged_copy_ok", "selected_matches", "staging_consumed", "generation_present",
                  "digest_stable_through_rename", "positions_rows_ok", "heard_at_rows_ok",
                  "positions_schema_ok")
        ev["status"] = "passed" if all(ev.get(k) is True for k in checks) else "incomplete"
    finally:
        print("GS05_PUBLISH_SILVER_EVIDENCE=" + json.dumps(ev, sort_keys=True), flush=True)
        spark.stop()


if __name__ == "__main__":
    main()
