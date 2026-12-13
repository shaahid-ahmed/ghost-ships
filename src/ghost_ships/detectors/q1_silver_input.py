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

Where the inputs can differ from the raw-file path (both pinned by tests):

- **Positions.** Silver keeps a position only when GS-02 ``classify`` calls both coordinates
  valid. The raw-file path accepts anything Python's ``float`` parses in range, which also
  accepts forms such as leading/trailing spaces or ``1_0``. Silver is the stricter of the two.
- **Focal vessels.** The raw-file path's first pass can make a vessel focal from a row whose time
  is invalid or outside the file's day. Silver quarantines such rows, so it cannot see them; a
  vessel focal only through a quarantined row is not focal here.

Every row of every requested day is checked against the frozen heard_at shape before any receipt
is selected, and any violation fails the whole read: exactly the 15 contract fields; nine-digit
MMSI; whole-second UTC time on the row's own ``date``, ``source_date`` and ``source_file``;
lowercase SHA-256 ``source_sha256``, ``source_row_key`` and ``source_snapshot``; the frozen
``schema_version``; coordinates both present (finite, in range) or both null and agreeing with
``has_valid_position``; typed QC fields; one source digest per day; one ``source_snapshot`` for the
whole read; exactly the requested days (an empty day is refused). These are shape and consistency
checks on the rows given: they do not authenticate the archive behind them, recompute row keys,
or prove that a persisted table is published, complete or selected (GS-05 acceptance). The Python
reader is for fixtures and bounded windows and refuses more than ``max_rows`` rows.
"""
from __future__ import annotations

import calendar
import datetime as dt
import math
import re

from ghost_ships.detectors import coverage_gaps as cg
from ghost_ships.ingest.validation import SCHEMA_VERSION

MMSI_RE = re.compile(r"[0-9]{9}\Z")
TIME_RE = re.compile(r"(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})Z\Z")
SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")
# frozen heard_at columns, in order (lake.silver_day._SCHEMA["heard_at"]; a test pins the match)
HEARD_AT_SCHEMA = (
    ("date", "string"), ("source_date", "string"), ("source_file", "string"),
    ("source_sha256", "string"), ("source_row_key", "string"), ("source_snapshot", "string"),
    ("schema_version", "string"), ("mmsi", "string"), ("event_time_utc", "timestamp"),
    ("longitude", "double"), ("latitude", "double"), ("has_valid_position", "boolean"),
    ("qc_flags", "array<string>"), ("same_time_conflict", "boolean"),
    ("duplicate_multiplicity", "bigint"),
)
FIELDS = frozenset(name for name, _ in HEARD_AT_SCHEMA)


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


def time_day(t: int) -> str:
    return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y-%m-%d")


def _sha(value, name):
    if not isinstance(value, str) or not SHA256_RE.fullmatch(value):
        raise ValueError(f"heard_at {name} is not a lowercase SHA-256")


def check_row(row) -> tuple[str, int, tuple[float, float] | None]:
    """Validate one heard_at row; return (mmsi, t, (lat, lon) or None). Fails closed."""
    if not isinstance(row, dict) or set(row) != FIELDS:
        raise ValueError("heard_at row does not have exactly the 15 contract fields")
    mmsi = row["mmsi"]
    if not isinstance(mmsi, str) or not MMSI_RE.fullmatch(mmsi):
        raise ValueError("heard_at mmsi is not a nine-digit string")
    t = _epoch(row["event_time_utc"])
    day = time_day(t)
    if row["date"] != day or row["source_date"] != day:
        raise ValueError("heard_at row date, source_date and event time disagree")
    if row["source_file"] != f"ais-{day}.csv.zst":
        raise ValueError("heard_at source_file does not match its source_date")
    for name in ("source_sha256", "source_row_key", "source_snapshot"):
        _sha(row[name], name)
    if row["schema_version"] != SCHEMA_VERSION:
        raise ValueError("heard_at schema_version differs from the frozen source schema")
    flags, conflict, multiplicity = row["qc_flags"], row["same_time_conflict"], row["duplicate_multiplicity"]
    if not isinstance(flags, (list, tuple)) or not all(isinstance(f, str) for f in flags):
        raise ValueError("heard_at qc_flags must be a list of strings")
    if not isinstance(conflict, bool):
        raise ValueError("heard_at same_time_conflict must be a boolean")
    if type(multiplicity) is not int or multiplicity < 1:
        raise ValueError("heard_at duplicate_multiplicity must be a positive integer")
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


def _days(eval_days, baseline_days):
    eval_days = [eval_days] if isinstance(eval_days, str) else sorted(eval_days)
    baseline_days = sorted(baseline_days)
    if set(eval_days) & set(baseline_days):
        raise ValueError("a day cannot be both an evaluation and a baseline day")
    for day in eval_days + baseline_days:
        if not isinstance(day, str) or dt.date.fromisoformat(day).isoformat() != day:
            raise ValueError(f"requested day {day!r} is not canonical YYYY-MM-DD")
    return eval_days, baseline_days


def receipts_from_heard_at(rows_by_day, region, eval_days, baseline_days, *, max_rows: int,
                           stats: dict | None = None):
    """Receipts and per-day source digests from heard_at rows, by the raw-file path's rule.

    ``rows_by_day`` maps each requested day to an iterable of heard_at rows (the in-memory
    contract form from ``lake.views.project_evidence``, or collected rows). Every row is checked
    before any receipt is selected. Returns ``(receipts, sources)`` with ``sources`` =
    {day: source SHA-256}. More than ``max_rows`` rows in total fails the read.
    """
    if type(max_rows) is not int or max_rows < 1:
        raise ValueError("max_rows must be a positive integer")
    eval_days, baseline_days = _days(eval_days, baseline_days)
    want = set(eval_days) | set(baseline_days)
    if set(rows_by_day) != want:
        raise ValueError(f"heard_at days {sorted(rows_by_day)} differ from requested {sorted(want)}")
    checked, sources, snapshots, total = {}, {}, set(), 0
    for day in sorted(want):
        out, digests = [], set()
        for row in rows_by_day[day]:
            total += 1
            if total > max_rows:
                raise ValueError("heard_at read exceeds max_rows; no partial result")
            mmsi, t, pos = check_row(row)
            if row["date"] != day:
                raise ValueError(f"heard_at partition {day} holds a row dated {row['date']}")
            digests.add(row["source_sha256"])
            snapshots.add(row["source_snapshot"])
            out.append((mmsi, t, pos))
        if len(digests) > 1:
            raise ValueError(f"heard_at partition {day} mixes source digests")
        if not digests:
            raise ValueError(f"heard_at partition {day} is empty; an empty day is not a validated day")
        checked[day], sources[day] = out, digests.pop()
    if len(snapshots) != 1:
        raise ValueError("heard_at rows come from more than one source_snapshot")
    focal = {m for day in eval_days for m, _, pos in checked[day] if pos and region.in_core(*pos)}
    near = lambda pos: pos is not None and region.in_margin(*pos)
    receipts, per_day = [], {}
    for day in sorted(want):
        keep_focal = day in eval_days
        kept = [cg.Receipt(m, t, pos[0] if pos else None, pos[1] if pos else None)
                for m, t, pos in checked[day] if (keep_focal and m in focal) or near(pos)]
        per_day[day] = {"heard_at_rows": len(checked[day]), "rows_kept": len(kept)}
        receipts += kept
    if stats is not None:
        stats.update(focal_vessels=len(focal), days=per_day, source_snapshot=next(iter(snapshots)))
    return receipts, sources


def receipts_df_from_heard_at(heard_at, region, eval_days, baseline_days):
    """Spark version: ``mmsi, t, lat, lon`` receipts from a heard_at DataFrame, same rule.

    Requires exactly the frozen heard_at schema and a UTC session. Every row of the requested
    days (by ``date``, or by event time when ``date`` is null) is checked with null-safe
    conditions before selection; one violation fails the read. Rows of other days are ignored.
    """
    from pyspark.sql import functions as F

    eval_days, baseline_days = _days(eval_days, baseline_days)
    want = sorted(set(eval_days) | set(baseline_days))
    if heard_at.sparkSession.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("Spark session timezone must be UTC")
    schema = tuple((f.name, f.dataType.simpleString()) for f in heard_at.schema)
    if schema != HEARD_AT_SCHEMA:
        raise ValueError("heard_at DataFrame does not have the frozen 15-column schema")
    col = F.col
    day_of_time = F.date_format("event_time_utc", "yyyy-MM-dd")
    rows = heard_at.where(F.coalesce(col("date"), day_of_time).isin(want))
    sha = r"^[0-9a-f]{64}$"
    lat, lon = col("latitude"), col("longitude")
    in_range = (~F.isnan(lat) & ~F.isnan(lon) & lat.between(-90.0, 90.0) & lon.between(-180.0, 180.0))
    conditions = [
        col("mmsi").rlike(r"^[0-9]{9}$"),
        col("event_time_utc").cast("double") == F.unix_timestamp("event_time_utc").cast("double"),
        col("date") == day_of_time,
        col("source_date") == col("date"),
        col("source_file") == F.concat(F.lit("ais-"), col("date"), F.lit(".csv.zst")),
        col("source_sha256").rlike(sha), col("source_row_key").rlike(sha),
        col("source_snapshot").rlike(sha),
        col("schema_version") == F.lit(SCHEMA_VERSION),
        col("qc_flags").isNotNull() & ~F.exists("qc_flags", lambda f: f.isNull()),
        col("same_time_conflict").isNotNull(),
        col("duplicate_multiplicity") >= 1,
        col("has_valid_position") == lon.isNotNull(),
        lon.isNull() == lat.isNull(),
        F.when(col("has_valid_position"), in_range).otherwise(F.lit(True)),
    ]
    ok = F.lit(True)
    for c in conditions:
        ok = ok & F.coalesce(c, F.lit(False))  # null is a violation, never a pass
    if rows.where(~ok).limit(1).count():
        raise ValueError("heard_at rows violate the contract (identity, time, provenance or coordinates)")
    per_day = {r["date"]: (r["digests"], r["sha"]) for r in
               rows.groupBy("date").agg(F.countDistinct("source_sha256").alias("digests"),
                                        F.min("source_sha256").alias("sha")).collect()}
    if sorted(per_day) != want or any(d != 1 for d, _ in per_day.values()):
        raise ValueError(f"heard_at must hold every requested day once with one source digest; got {sorted(per_day)}")
    if rows.select("source_snapshot").distinct().limit(2).count() != 1:
        raise ValueError("heard_at rows come from more than one source_snapshot")
    sources = {day: sha_ for day, (_, sha_) in per_day.items()}
    dlat = region.margin_km / 111.32
    dlon = region.margin_km / (111.32 * math.cos(math.radians(max(abs(region.south), abs(region.north)))))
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
