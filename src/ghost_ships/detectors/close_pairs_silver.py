"""GS-07: read one persisted GS-05 ``silver/positions`` day into ``close_pairs.Fix`` values.

Spark does the bounded selection and the timestamp formatting; every collected row then goes
through ``close_pairs.fix_from_position``, so the strict contract check still applies.

* The frozen positions schema (``docs/silver_positions_contract.md``, as persisted by
  ``ghost_ships.lake.silver_day``) must match exactly, and the session must be UTC.
* Every row must belong to ``source_date`` and carry whole-second UTC times; one snapshot only.
* ``event_time_utc`` is formatted to ``...Z`` on the JVM in the UTC session. Collecting a
  ``TimestampType`` into Python instead converts it through the *host* timezone.
* Rows are kept inside a study box (``close_pairs_day.selection_box``) when their speed could
  still form a contact: the Spark filter mirrors ``close_pairs_day.sog_eligible`` exactly.
* More than ``max_rows`` selected rows fails the whole day: no partial result is returned.
"""
from __future__ import annotations

from datetime import date

from ghost_ships.detectors import close_pairs as cp

# (name, Spark simpleString) in contract order; tested against ghost_ships.lake.silver_day.
POSITIONS_SCHEMA = (
    ("date", "string"), ("source_date", "string"), ("source_file", "string"),
    ("source_sha256", "string"), ("source_row_key", "string"), ("source_snapshot", "string"),
    ("schema_version", "string"), ("mmsi", "string"), ("event_time_utc", "timestamp"),
    ("longitude", "double"), ("latitude", "double"), ("sog_knots", "double"),
    ("qc_flags", "array<string>"), ("same_time_conflict", "boolean"),
    ("duplicate_multiplicity", "bigint"),
)
TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"


def select_fixes(positions, *, source_date: str, box: dict, max_knots: float, max_rows: int):
    """Return (fixes sorted by time then row key, identifier-free selection counts)."""
    from pyspark.sql import functions as F

    if type(max_rows) is not int or max_rows < 1:
        raise ValueError("max_rows must be a positive integer")
    try:
        if date.fromisoformat(source_date).isoformat() != source_date:
            raise ValueError
    except (TypeError, ValueError):
        raise ValueError("source_date must be canonical YYYY-MM-DD") from None
    if positions.sparkSession.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("Spark session timezone must be UTC")
    got = tuple((f.name, f.dataType.simpleString()) for f in positions.schema)
    if got != POSITIONS_SCHEMA:
        raise ValueError(f"positions schema differs from the frozen silver contract: {got}")

    col = F.col
    wrong_day = (col("date").isNull() | (col("date") != F.lit(source_date)) |
                 col("source_date").isNull() | (col("source_date") != F.lit(source_date)))
    if positions.filter(wrong_day).limit(1).count():
        raise ValueError(f"positions rows are not all from source_date {source_date}")
    sub_second = (col("event_time_utc").isNull() |
                  (F.date_format(col("event_time_utc"), "SSSSSS") != F.lit("000000")))
    if positions.filter(sub_second).limit(1).count():
        raise ValueError("event_time_utc must be whole UTC seconds")
    snapshots = [r[0] for r in positions.select("source_snapshot").distinct().limit(2).collect()]
    if len(snapshots) > 1:
        raise ValueError("positions day mixes source snapshots")

    lat, lon, sog = col("latitude"), col("longitude"), col("sog_knots")
    in_box = (lat.between(box["south"], box["north"]) &
              lon.between(box["west"], box["east"]))
    eligible = (sog.isNull() | F.isnan(sog) | (sog == F.lit(float("inf"))) |
                (sog == F.lit(float("-inf"))) | ((sog >= F.lit(0.0)) & (sog <= F.lit(float(max_knots)))))
    # One scan for all three counts (and the cap) instead of separate count actions.
    agg = positions.agg(F.count(F.lit(1)).alias("input_rows"),
                        F.count(F.when(in_box, 1)).alias("in_box"),
                        F.count(F.when(in_box & eligible, 1)).alias("selected")).first()
    if agg["selected"] > max_rows:
        raise ValueError(f"selection exceeds max_rows {max_rows}; no partial result")

    names = [name for name, _ in POSITIONS_SCHEMA]
    rows = positions.filter(in_box & eligible).select(
        *[F.date_format(col(n), TS_FORMAT).alias(n) if n == "event_time_utc" else col(n)
          for n in names]).collect()
    if len(rows) != agg["selected"]:
        raise ValueError(f"collected {len(rows)} rows but counted {agg['selected']}; input changed")
    fixes = sorted((cp.fix_from_position(r.asDict(recursive=True)) for r in rows),
                   key=lambda f: (f.t, f.row_id))
    counts = {"input_rows": agg["input_rows"], "in_box": agg["in_box"], "selected": len(fixes),
              "source_snapshot": snapshots[0] if snapshots else None,
              "sog_ineligible": agg["in_box"] - agg["selected"]}
    return fixes, counts
