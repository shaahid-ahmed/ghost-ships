"""GS-06 Q1 pilot input on Spark: raw daily AIS text -> exactly the receipts the oracle loads.

`q1_pilot.load_receipts` streams each validated day through Python's csv reader on one machine.
Here Spark reads the same raw files (on YARN, from HDFS; a .zst file is one task because zstd is
not splittable) and the executors parse every line with q1_pilot's own rules and helpers: the
MMSI pattern, GS-02 timestamp validation, the outside-source-day quarantine, position validity,
the region's core and margin boxes and the epoch conversion. Selection is the oracle's:

- focal vessels: a valid MMSI with a valid position inside the core box on the evaluation day
  (any timestamp, as in the oracle's first pass);
- evaluation day: every usable receipt of a focal vessel, plus positioned receipts in the margin;
- baseline days: positioned receipts in the margin.

The counts the oracle reports (rows read and kept per day, invalid MMSI/time, outside source day,
focal vessels) are computed the same way, so a cluster run can be reconciled with the oracle.

Line framing: Spark's text source splits on newlines, and parsing one physical line with the csv
module equals parsing the stream only when no record spans lines. The cluster runner checks every
day with `coverage_grid.require_line_framed` before upload; as a second guard, a line that ends
inside a quoted field fails the job here. The header must be the first line of each file (checked
by the runner) and appear exactly once per day (checked here).
"""
from __future__ import annotations

from collections import Counter
import csv
import pathlib
import re

from ghost_ships.detectors import q1_pilot as q1
from ghost_ships.ingest.validation import HEADER, classify

NAME_RE = re.compile(r"ais-(\d{4}-\d{2}-\d{2})\.csv(\.zst)?\Z")
ROW_SCHEMA = ("kind string, day string, mmsi string, t long, lat double, lon double, "
              "near boolean, n long")
COUNTED = ("header", "read", "bad_mmsi", "bad_time", "outside")


def source_day(path: str) -> str:
    """Day of a daily file from its name (input_file_name gives a URI; the last part is the name)."""
    m = NAME_RE.fullmatch(pathlib.PurePosixPath(str(path)).name)
    if not m:
        raise ValueError(f"{path}: not a NOAA daily file ais-YYYY-MM-DD.csv[.zst]")
    return m.group(1)


def _one_record(line: str, path: str) -> list:
    try:
        rows = list(csv.reader([line], strict=True))
    except csv.Error as exc:
        if "unexpected end of data" in str(exc):
            raise ValueError(f"{path}: a CSV record continues past the end of a physical line; "
                             "the day is not line-framed, so line-based readers would split it") from exc
        rows = list(csv.reader([line]))  # other quirks: parse exactly as the oracle's reader does
    if len(rows) != 1:
        raise ValueError(f"{path}: one physical line gave {len(rows)} CSV records")
    return rows[0]


def parse_partition(rows, eval_day: str, region):
    """Executor side: one pass over (line, file) pairs -> candidate receipts, focal MMSIs, counts.

    Decisions mirror q1_pilot.load_receipts (pass 1) and q1_pilot._rows_to_receipts line by line.
    Evaluation-day receipts are all emitted as candidates, because focal membership is only known
    after every evaluation-day line has been seen; the join that follows keeps the oracle's set.
    """
    counts: Counter = Counter()
    focal: set = set()
    for value, path in rows:
        day = source_day(path)
        row = _one_record(value, path)
        if row == HEADER:
            counts[("header", day)] += 1
            continue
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
                   near, None)
    for (kind, day), n in counts.items():
        yield (kind, day, None, None, None, None, None, n)
    for mmsi in focal:
        yield ("focal", eval_day, mmsi, None, None, None, None, None)


def load_receipts_spark(spark, paths, region, eval_day: str, baseline_days):
    """Receipts DataFrame (mmsi, t, lat, lon) and oracle-comparable counts for one pilot run."""
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    paths = [str(p) for p in paths]
    by_day = Counter(source_day(p) for p in paths)
    want = {eval_day, *baseline_days}
    if set(by_day) != want or any(n != 1 for n in by_day.values()):
        raise ValueError(f"input files must be exactly one per day for {sorted(want)}; got {dict(by_day)}")

    text = spark.read.text(paths).select("value", F.input_file_name().alias("file"))
    parsed = spark.createDataFrame(
        text.rdd.mapPartitions(lambda it: parse_partition(((r[0], r[1]) for r in it), eval_day, region)),
        ROW_SCHEMA).persist(StorageLevel.MEMORY_AND_DISK)

    counts = Counter()
    for r in (parsed.where(F.col("n").isNotNull()).groupBy("kind", "day")
              .agg(F.sum("n").alias("n")).collect()):
        counts[(r["kind"], r["day"])] = int(r["n"])
    bad_header = {d: counts[("header", d)] for d in sorted(want) if counts[("header", d)] != 1}
    if bad_header:
        raise ValueError(f"the frozen 2024 header must appear exactly once per day; header lines: {bad_header}")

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
    return receipts.select("mmsi", "t", "lat", "lon"), stats, parsed
