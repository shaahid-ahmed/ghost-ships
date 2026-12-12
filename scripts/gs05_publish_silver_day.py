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
      --source-snapshot <64-hex> --source-sha256 <64-hex>
"""
import argparse
import hashlib
import json
import sys


EXPECTED_ROWS = 7_292_731
SOURCE_DATE = "2024-01-02"
POSITIONS_SCHEMA = (
    ("date", "string"), ("source_date", "string"), ("source_file", "string"),
    ("source_sha256", "string"), ("source_row_key", "string"), ("source_snapshot", "string"),
    ("schema_version", "string"), ("mmsi", "string"), ("event_time_utc", "timestamp"),
    ("longitude", "double"), ("latitude", "double"), ("sog_knots", "double"),
    ("qc_flags", "array<string>"), ("same_time_conflict", "boolean"),
    ("duplicate_multiplicity", "bigint"),
)


HEARD_AT_SCHEMA = tuple(("has_valid_position", "boolean") if name == "sog_knots"
                        else (name, typ) for name, typ in POSITIONS_SCHEMA)


def verify_generation_tables(spark, uri, *, source_snapshot, source_sha256,
                             source_date, expected_rows):
    """Fail before selection unless both persisted silver branches match the bound source."""
    from pyspark.sql import functions as F

    result = {}
    for branch, expected_schema in (("positions", POSITIONS_SCHEMA),
                                    ("heard_at", HEARD_AT_SCHEMA)):
        frame = spark.read.parquet(uri + "/" + branch)
        schema = tuple((f.name, f.dataType.simpleString()) for f in frame.schema)
        if schema != expected_schema:
            raise ValueError(f"{branch} schema differs from frozen silver contract")
        wrong = (F.col("source_snapshot").isNull() | (F.col("source_snapshot") != source_snapshot)
                 | F.col("source_sha256").isNull() | (F.col("source_sha256") != source_sha256)
                 | F.col("source_date").isNull() | (F.col("source_date") != source_date)
                 | F.col("date").isNull() | (F.col("date") != source_date)
                 | F.col("source_file").isNull()
                 | (F.col("source_file") != f"ais-{source_date}.csv.zst"))
        totals = frame.agg(F.count(F.lit(1)).alias("rows"),
                           F.count(F.when(wrong, 1)).alias("wrong_source")).first()
        if totals["wrong_source"]:
            raise ValueError(f"{branch} source snapshot/date/digest differs from declared input")
        if totals["rows"] != expected_rows:
            raise ValueError(f"{branch} row count differs from declared complete day")
        result[branch + "_rows"] = totals["rows"]
        result[branch + "_schema"] = [list(c) for c in schema]
        result[branch + "_schema_ok"] = True
    return result


def make_generation_verifier(spark, backend, digest, *, source_snapshot,
                             source_sha256, source_date, expected_rows,
                             table_root=str, on_verified=None):
    """Validate ready tables and source labels before returning a content digest."""
    def verify(uri, supplied_snapshot):
        if supplied_snapshot != source_snapshot:
            raise ValueError("remote source binding differs from declared snapshot")
        for branch in ("positions", "heard_at"):
            if not backend.exists(uri + "/" + branch + "/_SUCCESS"):
                raise ValueError(f"{branch} has no ready marker")
        checks = verify_generation_tables(
            spark, table_root(uri), source_snapshot=source_snapshot,
            source_sha256=source_sha256, source_date=source_date,
            expected_rows=expected_rows)
        value, files = digest(uri)
        if not files:
            raise ValueError("verified generation has no files")
        if on_verified is not None:
            on_verified(checks)
        return value
    return verify


def manifest_digest(fs, path, uri):
    """Digest sorted HDFS files, rejecting any missing content checksum."""
    base = uri.rstrip("/") + "/"
    entries = []
    it = fs.listFiles(path(uri), True)
    while it.hasNext():
        st = it.next()
        full = st.getPath().toString()
        if not full.startswith(base):
            raise ValueError("manifest file lies outside generation")
        cks = fs.getFileChecksum(st.getPath())
        if cks is None:
            raise ValueError("HDFS file checksum missing")
        entries.append([full[len(base):], int(st.getLen()), cks.toString()])
    entries.sort()
    blob = json.dumps(entries, separators=(",", ":")).encode()
    return hashlib.sha256(blob).hexdigest(), len(entries)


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
    p.add_argument("--source-sha256", required=True, help="source archive SHA-256 from #49 receipt")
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

    def digest(uri):
        return manifest_digest(fs, Path, uri)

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

        staged_digest, staged_files = digest(staged)
        ev["staged_manifest_sha256"] = staged_digest
        ev["staged_file_count"] = staged_files
        verify = make_generation_verifier(
            spark, backend, digest, source_snapshot=expected_snapshot,
            source_sha256=args.source_sha256, source_date=SOURCE_DATE,
            expected_rows=EXPECTED_ROWS,
            on_verified=lambda checks: ev.setdefault("preselection", checks))

        # publish + atomically select only after BOTH branches have passed
        # row counts, complete schemas, ready markers and source-label checks.
        item = publish_hdfs_snapshot(backend, staged, root, args.generation,
                                     source_snapshot=expected_snapshot, verify_generation=verify)
        ev["published_item"] = item
        ev["selected_matches"] = read_hdfs_selected(backend, root, verify) == item
        ev["staging_consumed"] = not backend.exists(staged)
        gen_dir = root + "/generations/" + args.generation
        ev["generation_present"] = backend.exists(gen_dir + "/positions") and backend.exists(gen_dir + "/heard_at")
        # digest stable across the cross-dir rename (bytes unchanged)
        ev["digest_stable_through_rename"] = item["manifest_sha256"] == staged_digest

        # Recheck the SELECTED generation independently after the pointer swap.
        post = verify_generation_tables(
            spark, gen_dir, source_snapshot=expected_snapshot,
            source_sha256=args.source_sha256, source_date=SOURCE_DATE,
            expected_rows=EXPECTED_ROWS)
        ev.update(post)
        ev["postselection_verified"] = True
        ev["preselection_verified"] = (ev.get("preselection") == post)
        ev["positions_rows_ok"] = post["positions_rows"] == EXPECTED_ROWS
        ev["heard_at_rows_ok"] = post["heard_at_rows"] == EXPECTED_ROWS

        checks = ("staged_copy_ok", "selected_matches", "staging_consumed", "generation_present",
                  "digest_stable_through_rename", "preselection_verified", "postselection_verified",
                  "positions_rows_ok", "heard_at_rows_ok", "positions_schema_ok", "heard_at_schema_ok")
        ev["status"] = "passed" if all(ev.get(k) is True for k in checks) else "incomplete"
    finally:
        print("GS05_PUBLISH_SILVER_EVIDENCE=" + json.dumps(ev, sort_keys=True), flush=True)
        spark.stop()


if __name__ == "__main__":
    main()
