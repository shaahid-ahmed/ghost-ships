"""GS-06 Q1 pilot input on Spark: raw daily AIS files -> exactly the receipts the oracle loads.

`q1_pilot.load_receipts` streams each validated day through zstd and Python's csv reader on one
machine. Here each day is one Spark task. `binaryFiles` hands the task the file's exact bytes (on
YARN, from HDFS); the task hashes those bytes (SHA-256) and decodes and parses the very same bytes
as one stream, with the oracle's reader settings: the zstd CLI with the oracle's flags (the
`zstandard` module only if no binary exists), UTF-8 with replacement, `csv.reader` with
newline="", and the frozen 2024 header as the first record. So the hash recorded for a day is the
hash of what was parsed, and quoted multi-line records are read exactly as the oracle reads them.

Every record then goes through q1_pilot's own rules and helpers: the MMSI pattern, GS-02 timestamp
validation, the outside-source-day quarantine, position validity, the region's core and margin
boxes and the epoch conversion. Selection is the oracle's:

- focal vessels: a valid MMSI with a valid position inside the core box on the evaluation day
  (any timestamp, as in the oracle's first pass);
- evaluation day: every usable receipt of a focal vessel, plus positioned receipts in the margin;
- baseline days: positioned receipts in the margin.

The counts the oracle reports (rows read and kept per day, invalid MMSI/time, outside source day,
focal vessels) are computed the same way, so a cluster run can be reconciled with the oracle.
"""
from __future__ import annotations

from collections import Counter
import csv
import hashlib
import io
import pathlib
import re
import shutil
import subprocess
import threading

from ghost_ships.detectors import q1_pilot as q1
from ghost_ships.ingest.validation import HEADER, classify

NAME_RE = re.compile(r"ais-(\d{4}-\d{2}-\d{2})\.csv\.zst\Z")
ROW_SCHEMA = ("kind string, day string, mmsi string, t long, lat double, lon double, "
              "near boolean, n long, info string")
# zstd binaries to try on an executor, whose PATH may not include the conda environment
ZSTD_CANDIDATES = ("zstd", "/opt/conda/default/bin/zstd", "/usr/bin/zstd", "/usr/local/bin/zstd",
                   "/opt/homebrew/bin/zstd")


def source_day(path: str) -> str:
    """Day of a daily file from its name (Spark gives a URI; the last part is the name)."""
    m = NAME_RE.fullmatch(pathlib.PurePosixPath(str(path)).name)
    if not m:
        raise ValueError(f"{path}: not a NOAA daily file ais-YYYY-MM-DD.csv.zst")
    return m.group(1)


def _zstd_binary():
    return next((found for c in ZSTD_CANDIDATES if (found := shutil.which(c))), None)


def records(content: bytes, name: str):
    """(decoder, record iterator) over one compressed day, read exactly as q1_pilot.stream_rows."""
    exe = _zstd_binary()
    if exe:
        return "zstd-cli", _cli_records(exe, content, name)
    try:
        import zstandard
    except ImportError:
        raise RuntimeError("no zstd decoder on this executor (no zstd binary, no zstandard module)") from None
    stream = zstandard.ZstdDecompressor().stream_reader(io.BytesIO(content), read_across_frames=True)
    return "zstandard", _csv_records(stream, name)


def _csv_records(binary, name):
    reader = csv.reader(io.TextIOWrapper(binary, encoding="utf-8", errors="replace", newline=""))
    if next(reader, None) != HEADER:
        raise ValueError(f"{name}: header differs from the frozen 2024 schema")
    yield from reader


def _cli_records(exe, content, name):
    proc = subprocess.Popen([exe, "-q", "-d", "-c", "-M128MB"], stdin=subprocess.PIPE,
                            stdout=subprocess.PIPE)

    def feed():
        try:
            proc.stdin.write(content)
        except BrokenPipeError:
            pass  # the decoder stopped early; its exit status reports why
        finally:
            try:
                proc.stdin.close()
            except BrokenPipeError:
                pass

    feeder = threading.Thread(target=feed, daemon=True)
    feeder.start()
    try:
        yield from _csv_records(proc.stdout, name)
    except BaseException:
        proc.kill()
        raise
    finally:
        proc.stdout.close()
        rc = proc.wait()
        feeder.join()
    if rc != 0:  # reached only after the whole day was read
        raise ValueError(f"{name}: decoder failed with exit code {rc}")


def select(rows, day: str, eval_day: str, region, counts: Counter, focal: set):
    """q1_pilot's per-record decisions; yields candidate receipts and fills counts and focal.

    Evaluation-day receipts are all candidates, because focal membership is only known after every
    evaluation-day record has been seen; the join that follows keeps the oracle's set.
    """
    for row in rows:
        counts[("read", day)] += 1
        long_enough = len(row) > q1.I_LAT
        pos = q1._position(row[q1.I_LAT], row[q1.I_LON]) if long_enough else None
        if (day == eval_day and long_enough and q1.MMSI_RE.fullmatch(row[q1.I_MMSI])
                and pos and region.in_core(*pos)):
            focal.add(row[q1.I_MMSI])
        if not long_enough:
            counts[("bad_time", day)] += 1
            continue
        mmsi, ts = row[q1.I_MMSI], row[q1.I_TIME]
        if not q1.MMSI_RE.fullmatch(mmsi):
            counts[("bad_mmsi", day)] += 1
            continue
        if classify("base_date_time", ts) != "valid":
            counts[("bad_time", day)] += 1
            continue
        if ts[:10] != day:
            counts[("outside", day)] += 1
            continue
        near = pos is not None and region.in_margin(*pos)
        if day == eval_day or near:
            yield ("cand", day, mmsi, q1.epoch(ts), pos[0] if pos else None, pos[1] if pos else None,
                   near, None, None)


def parse_partition(files, eval_day: str, region):
    """Executor side: for each (path, bytes) day, one source row (hash of those bytes), then the
    candidate receipts, counts and focal MMSIs parsed from the same bytes."""
    for path, content in files:
        day = source_day(path)
        name = pathlib.PurePosixPath(str(path)).name
        decoder, rows = records(content, name)
        yield ("source", day, None, None, None, None, None, len(content),
               hashlib.sha256(content).hexdigest() + " " + decoder)
        counts, focal = Counter(), set()
        yield from select(rows, day, eval_day, region, counts, focal)
        for (kind, d), n in counts.items():
            yield (kind, d, None, None, None, None, None, n, None)
        for mmsi in focal:
            yield ("focal", eval_day, mmsi, None, None, None, None, None, None)


def consumed_sources(parsed) -> dict:
    """{day: {sha256, bytes, decoder}} as hashed by the tasks that parsed each day."""
    out = {}
    for r in parsed.where(parsed.kind == "source").collect():
        if r["day"] in out:
            raise ValueError(f"day {r['day']} was read more than once in one input")
        sha, decoder = r["info"].split(" ")
        out[r["day"]] = {"sha256": sha, "bytes": int(r["n"]), "decoder": decoder}
    return dict(sorted(out.items()))


def load_receipts_spark(spark, paths, region, eval_day: str, baseline_days):
    """Receipts DataFrame (mmsi, t, lat, lon), oracle-comparable counts, the consumed sources and
    the persisted parsed frame (keep it until the run ends; consumed_sources(parsed) re-checks)."""
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    paths = [str(p) for p in paths]
    by_day = Counter(source_day(p) for p in paths)
    want = {eval_day, *baseline_days}
    if set(by_day) != want or any(n != 1 for n in by_day.values()):
        raise ValueError(f"input files must be exactly one per day for {sorted(want)}; got {dict(by_day)}")

    files = spark.sparkContext.binaryFiles(",".join(paths), minPartitions=len(paths))
    parsed = spark.createDataFrame(
        files.mapPartitions(lambda it: parse_partition(it, eval_day, region)),
        ROW_SCHEMA).persist(StorageLevel.MEMORY_AND_DISK)

    sources = consumed_sources(parsed)
    if sorted(sources) != sorted(want):
        raise ValueError(f"parsed days {sorted(sources)} differ from the requested days {sorted(want)}")
    counts = Counter()
    for r in (parsed.where(F.col("n").isNotNull() & (F.col("kind") != "source"))
              .groupBy("kind", "day").agg(F.sum("n").alias("n")).collect()):
        counts[(r["kind"], r["day"])] = int(r["n"])

    focal = parsed.where(F.col("kind") == "focal").select("mmsi").distinct()
    focal_n = focal.count()
    cand = parsed.where(F.col("kind") == "cand")
    on_eval = (cand.where(F.col("day") == eval_day)
               .join(F.broadcast(focal.withColumn("is_focal", F.lit(True))), "mmsi", "left")
               .where(F.col("near") | F.col("is_focal").isNotNull()))
    baseline = cand.where((F.col("day") != eval_day) & F.col("near"))
    cols = ["day", "mmsi", "t", "lat", "lon"]
    receipts = on_eval.select(*cols).unionByName(baseline.select(*cols))
    kept = {r["day"]: int(r["count"]) for r in receipts.groupBy("day").count().collect()}

    stats = {
        "days": {d: {"rows_read": counts[("read", d)], "rows_kept": kept.get(d, 0)} for d in sorted(want)},
        "focal_vessels": focal_n,
        "rows_invalid_mmsi": sum(counts[("bad_mmsi", d)] for d in want),
        "rows_invalid_time": sum(counts[("bad_time", d)] for d in want),
        "rows_outside_source_date": sum(counts[("outside", d)] for d in want),
    }
    return receipts.select("mmsi", "t", "lat", "lon"), stats, sources, parsed
