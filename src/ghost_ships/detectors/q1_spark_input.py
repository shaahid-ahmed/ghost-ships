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
boxes and the epoch conversion. Selection is the oracle's (q1_pilot.load_receipts_window), for one
evaluation day (the pilot) or several (a month):

- focal vessels: a valid MMSI with a valid position inside the core box on ANY evaluation day
  (any timestamp, as in the oracle's first pass);
- evaluation days: every usable receipt of a focal vessel, plus positioned receipts in the margin;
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


def focal_mmsi(rows, region) -> set:
    """Pass-1 rule of q1_pilot.load_receipts_window: a valid MMSI with a valid core position."""
    found = set()
    for row in rows:
        if len(row) > q1.I_LAT and q1.MMSI_RE.fullmatch(row[q1.I_MMSI]):
            pos = q1._position(row[q1.I_LAT], row[q1.I_LON])
            if pos and region.in_core(*pos):
                found.add(row[q1.I_MMSI])
    return found


def select(rows, day: str, region, counts: Counter, keep):
    """q1_pilot._rows_to_receipts, record by record: count every outcome and yield the usable
    receipts that `keep(mmsi, near)` accepts."""
    for row in rows:
        counts[("read", day)] += 1
        if len(row) <= q1.I_LAT:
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
        pos = q1._position(row[q1.I_LAT], row[q1.I_LON])
        near = pos is not None and region.in_margin(*pos)
        if keep(mmsi, near):
            yield ("cand", day, mmsi, q1.epoch(ts), pos[0] if pos else None, pos[1] if pos else None,
                   near, None, None)


def _source_row(day, content, decoder):
    return ("source", day, None, None, None, None, None, len(content),
            hashlib.sha256(content).hexdigest() + " " + decoder)


def focal_partition(files, region):
    """Pass 1 (evaluation days only): source hash rows and focal MMSIs."""
    for path, content in files:
        day = source_day(path)
        decoder, rows = records(content, pathlib.PurePosixPath(str(path)).name)
        yield _source_row(day, content, decoder)
        for mmsi in focal_mmsi(rows, region):
            yield ("focal", day, mmsi, None, None, None, None, None, None)


def parse_partition(files, eval_days, region, focal):
    """Pass 2 (every day): source hash rows, counts, and the receipts the oracle keeps: on an
    evaluation day every receipt of a focal vessel or near the region, otherwise near only."""
    for path, content in files:
        day = source_day(path)
        decoder, rows = records(content, pathlib.PurePosixPath(str(path)).name)
        yield _source_row(day, content, decoder)
        counts = Counter()
        if day in eval_days:
            keep = lambda mmsi, near: near or mmsi in focal
        else:
            keep = lambda mmsi, near: near
        yield from select(rows, day, region, counts, keep)
        for (kind, d), n in counts.items():
            yield (kind, d, None, None, None, None, None, n, None)


def consumed_sources(parsed) -> dict:
    """{day: {sha256, bytes, decoder}} as hashed by the tasks that parsed each day."""
    out = {}
    for r in parsed.where(parsed.kind == "source").collect():
        if r["day"] in out:
            raise ValueError(f"day {r['day']} was read more than once in one input")
        sha, decoder = r["info"].split(" ")
        out[r["day"]] = {"sha256": sha, "bytes": int(r["n"]), "decoder": decoder}
    return dict(sorted(out.items()))


def load_receipts_spark(spark, paths, region, eval_days, baseline_days):
    """Receipts DataFrame (mmsi, t, lat, lon), oracle-comparable counts, the consumed sources and
    the persisted pass-2 frame (keep it until the run ends; consumed_sources(parsed) re-checks).

    ``eval_days`` is one day (the pilot) or several (a month): the same rule as
    q1_pilot.load_receipts_window. Pass 1 reads the evaluation days and collects the focal MMSIs
    (a small set) to the driver; pass 2 reads every day with that set broadcast, so only kept
    receipts are ever materialised. Both passes hash the bytes they parse; they must agree.
    """
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    eval_days = [eval_days] if isinstance(eval_days, str) else sorted(eval_days)
    eval_set = frozenset(eval_days)
    paths = [str(p) for p in paths]
    by_day = Counter(source_day(p) for p in paths)
    want = set(eval_days) | set(baseline_days)
    if set(by_day) != want or any(n != 1 for n in by_day.values()) or eval_set & set(baseline_days):
        raise ValueError(f"input files must be exactly one per day for {sorted(want)}; got {dict(by_day)}")
    sc = spark.sparkContext
    eval_paths = [p for p in paths if source_day(p) in eval_set]

    first = spark.createDataFrame(
        sc.binaryFiles(",".join(eval_paths), minPartitions=len(eval_paths))
        .mapPartitions(lambda it: focal_partition(it, region)), ROW_SCHEMA).persist(StorageLevel.MEMORY_AND_DISK)
    first_sources = consumed_sources(first)
    focal = frozenset(r["mmsi"] for r in first.where(F.col("kind") == "focal").select("mmsi").distinct().collect())
    first.unpersist()
    shared = sc.broadcast(focal)

    parsed = spark.createDataFrame(
        sc.binaryFiles(",".join(paths), minPartitions=len(paths))
        .mapPartitions(lambda it: parse_partition(it, eval_set, region, shared.value)),
        ROW_SCHEMA).persist(StorageLevel.MEMORY_AND_DISK)
    sources = consumed_sources(parsed)
    if sorted(sources) != sorted(want):
        raise ValueError(f"parsed days {sorted(sources)} differ from the requested days {sorted(want)}")
    if any(first_sources[d] != sources[d] for d in eval_days):
        raise ValueError("an evaluation day's bytes differed between the two passes")
    counts = Counter()
    for r in (parsed.where(F.col("n").isNotNull() & (F.col("kind") != "source"))
              .groupBy("kind", "day").agg(F.sum("n").alias("n")).collect()):
        counts[(r["kind"], r["day"])] = int(r["n"])
    receipts = parsed.where(F.col("kind") == "cand")
    kept = {r["day"]: int(r["count"]) for r in receipts.groupBy("day").count().collect()}
    stats = {
        "days": {d: {"rows_read": counts[("read", d)], "rows_kept": kept.get(d, 0)} for d in sorted(want)},
        "focal_vessels": len(focal),
        "rows_invalid_mmsi": sum(counts[("bad_mmsi", d)] for d in want),
        "rows_invalid_time": sum(counts[("bad_time", d)] for d in want),
        "rows_outside_source_date": sum(counts[("outside", d)] for d in want),
    }
    return receipts.select("mmsi", "t", "lat", "lon"), stats, sources, parsed
