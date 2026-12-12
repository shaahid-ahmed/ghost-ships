"""GS-06 Q1 input from GS-05 ``silver/heard_at`` rows instead of raw daily files (draft slice).

Q1 needs one table: ``silver/heard_at`` (docs/silver_heard_at_contract.md). It holds every usable
receipt (valid MMSI and UTC time on its own source day), with longitude/latitude only when both
are valid, so it supplies the focal vessels' complete heard timelines and the peers' positions.
``silver/positions`` is the valid-position subset and adds nothing Q1 uses.

Selection is ``q1_pilot.load_receipts_window``'s rule, applied to silver rows: focal vessels
have a valid position inside the core box on any evaluation day; evaluation days keep every
receipt of a focal vessel plus positioned receipts of anyone in the margin box; baseline days keep
margin receipts only. The result is the detector's input, ``coverage_gaps.Receipt`` objects (or a
``mmsi, t, lat, lon`` Spark DataFrame for ``coverage_gaps_spark``), plus the per-day source digest
so the caller derives the same ``source_snapshot`` and event IDs as the raw-file path.

Where the inputs can differ from the raw-file path (tested, and audited on real files by
``scripts/q1_silver_audit.py``):

- **Positions.** Silver keeps a position only when GS-02 ``classify`` calls both coordinates
  valid. The raw-file path accepts anything Python's ``float`` parses in range, which also
  accepts forms such as leading/trailing spaces or ``1_0``. Silver is the stricter of the two.
- **Focal vessels.** The raw-file path's first pass can make a vessel focal from a row whose time
  is invalid or outside the file's day. Silver quarantines such rows, so it cannot see them; a
  vessel focal only through a quarantined row is not focal here.

Every row is checked against the contract before use (nine-digit MMSI, canonical UTC time on the
row's own date, coordinates both present or both absent and consistent with
``has_valid_position``, one source file and digest per day). Any violation, a missing requested
day or an unrequested day fails closed. This module reads rows; it does not verify that a
persisted table was published, complete or archive-attested (GS-05 acceptance).
"""
from __future__ import annotations

from collections import defaultdict
import calendar
import datetime as dt
import math
import re

from ghost_ships.detectors import coverage_gaps as cg

MMSI_RE = re.compile(r"[0-9]{9}\Z")
TIME_RE = re.compile(r"(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})Z\Z")
SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")
REQUIRED = ("date", "source_date", "source_file", "source_sha256", "mmsi", "event_time_utc",
            "longitude", "latitude", "has_valid_position")


def _epoch(value) -> int:
    """UTC epoch seconds of a contract timestamp: canonical ``...Z`` text or an aware datetime."""
    if isinstance(value, str):
        m = TIME_RE.fullmatch(value)
        if not m:
            raise ValueError("event_time_utc is not canonical YYYY-MM-DDTHH:MM:SSZ")
        y, mo, d, h, mi, s = map(int, m.groups())
        try:
            dt.datetime(y, mo, d, h, mi, s)
        except ValueError as exc:
            raise ValueError("event_time_utc is not a calendar time") from exc
        return calendar.timegm((y, mo, d, h, mi, s))
    if isinstance(value, dt.datetime):
        if value.tzinfo is None or value.utcoffset() != dt.timedelta(0) or value.microsecond:
            raise ValueError("event_time_utc must be a whole-second UTC datetime")
        return calendar.timegm(value.utctimetuple())
    raise ValueError("event_time_utc has an unsupported type")


def check_row(row) -> tuple[str, int, tuple[float, float] | None]:
    """Validate one heard_at row; return (mmsi, t, (lat, lon) or None). Fails closed."""
    missing = [k for k in REQUIRED if k not in row]
    if missing:
        raise ValueError(f"heard_at row lacks contract fields {missing}")
    mmsi = row["mmsi"]
    if not isinstance(mmsi, str) or not MMSI_RE.fullmatch(mmsi):
        raise ValueError("heard_at mmsi is not a nine-digit string")
    t = _epoch(row["event_time_utc"])
    day = time_day(t)
    if row["date"] != day or row["source_date"] != day:
        raise ValueError("heard_at row date, source_date and event time disagree")
    if row["source_file"] != f"ais-{day}.csv.zst":
        raise ValueError("heard_at source_file does not match its source_date")
    if not isinstance(row["source_sha256"], str) or not SHA256_RE.fullmatch(row["source_sha256"]):
        raise ValueError("heard_at source_sha256 is not a lowercase SHA-256")
    lon, lat, valid = row["longitude"], row["latitude"], row["has_valid_position"]
    if not isinstance(valid, bool):
        raise ValueError("has_valid_position must be a boolean")
    if (lon is None) != (lat is None) or valid != (lon is not None):
        raise ValueError("coordinates must be both present (valid) or both null (invalid)")
    if not valid:
        return mmsi, t, None
    if (type(lon) is not float or type(lat) is not float or not math.isfinite(lon)
            or not math.isfinite(lat) or not -180 <= lon <= 180 or not -90 <= lat <= 90):
        raise ValueError("heard_at coordinates are not finite in-range doubles")
    return mmsi, t, (lat, lon)


def time_day(t: int) -> str:
    return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y-%m-%d")


def receipts_from_heard_at(rows_by_day, region, eval_days, baseline_days, stats: dict | None = None):
    """Receipts and per-day source digests from heard_at rows, by the raw-file path's rule.

    ``rows_by_day`` maps each requested day to an iterable of heard_at rows (the in-memory
    contract form from ``lake.views.project_evidence``, or collected rows). Returns
    ``(receipts, sources)`` with ``sources`` = {day: source SHA-256}. Iterables are read twice
    (focal pass, then selection), so pass lists or re-iterable views.
    """
    eval_days = [eval_days] if isinstance(eval_days, str) else sorted(eval_days)
    baseline_days = sorted(baseline_days)
    want = set(eval_days) | set(baseline_days)
    if set(eval_days) & set(baseline_days):
        raise ValueError("a day cannot be both an evaluation and a baseline day")
    if set(rows_by_day) != want:
        raise ValueError(f"heard_at days {sorted(rows_by_day)} differ from requested {sorted(want)}")
    checked, sources = {}, {}
    for day in sorted(want):
        out, digests = [], set()
        for row in rows_by_day[day]:
            mmsi, t, pos = check_row(row)
            if row["date"] != day:
                raise ValueError(f"heard_at partition {day} holds a row dated {row['date']}")
            digests.add(row["source_sha256"])
            out.append((mmsi, t, pos))
        if len(digests) > 1:
            raise ValueError(f"heard_at partition {day} mixes source digests")
        if not digests:
            raise ValueError(f"heard_at partition {day} is empty; an empty day is not a validated day")
        checked[day], sources[day] = out, digests.pop()
    focal = {m for day in eval_days for m, _, pos in checked[day] if pos and region.in_core(*pos)}
    near = lambda pos: pos is not None and region.in_margin(*pos)
    receipts = []
    per_day = {}
    for day in sorted(want):
        keep_focal = day in eval_days
        kept = [cg.Receipt(m, t, pos[0] if pos else None, pos[1] if pos else None)
                for m, t, pos in checked[day] if (keep_focal and m in focal) or near(pos)]
        per_day[day] = {"heard_at_rows": len(checked[day]), "rows_kept": len(kept)}
        receipts += kept
    if stats is not None:
        stats.update(focal_vessels=len(focal), days=per_day)
    return receipts, sources


def receipts_df_from_heard_at(heard_at, region, eval_days, baseline_days):
    """Spark version: ``mmsi, t, lat, lon`` receipts from a heard_at DataFrame, same rule.

    Expects the silver schema (``event_time_utc`` a timestamp in a UTC session). Rows outside
    the requested days are excluded; a requested day with no rows, a row whose date and event
    time disagree, or inconsistent coordinates fail closed before any receipt is returned.
    """
    from pyspark.sql import functions as F

    eval_days = [eval_days] if isinstance(eval_days, str) else sorted(eval_days)
    want = sorted(set(eval_days) | set(baseline_days))
    if set(eval_days) & set(baseline_days):
        raise ValueError("a day cannot be both an evaluation and a baseline day")
    if heard_at.sparkSession.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("Spark session timezone must be UTC")
    col = F.col
    rows = heard_at.where(col("date").isin(want))
    bad = (col("mmsi").isNull() | ~col("mmsi").rlike(r"^[0-9]{9}$") | col("event_time_utc").isNull()
           | (F.date_format("event_time_utc", "yyyy-MM-dd") != col("date"))
           | (col("source_date") != col("date"))
           | col("has_valid_position").isNull()
           | (col("longitude").isNull() != col("latitude").isNull())
           | (col("has_valid_position") != col("longitude").isNotNull())
           | (col("event_time_utc").cast("double") != F.unix_timestamp("event_time_utc").cast("double")))
    if rows.where(bad).limit(1).count():
        raise ValueError("heard_at rows violate the contract (identity, time, date or coordinates)")
    per_day = {r["date"]: (r["n"], r["digests"]) for r in
               rows.groupBy("date").agg(F.count(F.lit(1)).alias("n"),
                                        F.countDistinct("source_sha256").alias("digests")).collect()}
    if sorted(per_day) != want or any(d != 1 for _, d in per_day.values()):
        raise ValueError(f"heard_at must hold every requested day once with one source digest; got {sorted(per_day)}")
    sources = {r["date"]: r["source_sha256"] for r in
               rows.select("date", "source_sha256").distinct().collect()}
    dlat = region.margin_km / 111.32
    dlon = region.margin_km / (111.32 * math.cos(math.radians(max(abs(region.south), abs(region.north)))))
    lat, lon = col("latitude"), col("longitude")
    core = (lat >= region.south) & (lat <= region.north) & (lon >= region.west) & (lon <= region.east)
    margin = ((lat >= region.south - dlat) & (lat <= region.north + dlat)
              & (lon >= region.west - dlon) & (lon <= region.east + dlon))
    focal = (rows.where(col("date").isin(eval_days) & col("has_valid_position") & core)
             .select("mmsi").distinct().withColumn("focal", F.lit(True)))
    joined = rows.join(F.broadcast(focal), "mmsi", "left")
    keep = ((col("date").isin(eval_days) & col("focal").isNotNull())
            | (col("has_valid_position") & margin))
    receipts = joined.where(keep).select(
        "mmsi", F.unix_timestamp("event_time_utc").cast("long").alias("t"),
        lat.alias("lat"), lon.alias("lon"))
    return receipts, sources
