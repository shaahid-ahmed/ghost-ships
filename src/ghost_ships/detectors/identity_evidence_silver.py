"""GS-08: read one persisted GS-05 ``silver/positions`` day into the Spark MMSI-partitioned run.

Unlike GS-07 (a spatial/speed study box), GS-08 needs every valid-position row of the day:
identity/position evidence is evaluated per vessel across its whole day, not a region. Spark
does the bounded selection and the timestamp formatting; the result is a DataFrame matching
``identity_evidence_spark.POSITION_SCHEMA`` exactly, so it can be handed straight to
``identity_evidence_spark.check_identity_evidence_spark`` with no further conversion.

* The frozen positions schema (``docs/silver_positions_contract.md``, as persisted by
  ``ghost_ships.lake.silver_day``) must match exactly, and the session must be UTC.
* Every row must belong to ``source_date`` and carry whole-second UTC times; one snapshot only.
* ``event_time_utc`` is formatted to ``...Z`` on the JVM in the UTC session, the same
  canonical string the reference and the Spark path both require (collecting a
  ``TimestampType`` instead converts it through the *host* timezone).
* More than ``max_rows`` rows fails the whole day: no partial result is returned. Unlike
  GS-07 this bounds the day's full row count, since there is no box/speed filter to size it
  down first.

Not a lake reader for any other detector and not a YARN run by itself; pair with
``scripts/gs08_silver_day.py`` for that.
"""
from __future__ import annotations

from datetime import date

from ghost_ships.detectors.close_pairs_silver import POSITIONS_SCHEMA, TS_FORMAT
from ghost_ships.detectors.identity_evidence_spark import POSITION_FIELDS


def select_positions_day(positions, *, source_date: str, max_rows: int):
    """Return (DataFrame matching identity_evidence_spark.POSITION_SCHEMA, identifier-free counts)."""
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

    agg = positions.agg(F.count(F.lit(1)).alias("input_rows")).first()
    if agg["input_rows"] > max_rows:
        raise ValueError(f"input exceeds max_rows {max_rows}; no partial result")

    out = positions.select(
        *[F.date_format(col(n), TS_FORMAT).alias(n) if n == "event_time_utc" else col(n)
          for n in POSITION_FIELDS])
    counts = {"input_rows": agg["input_rows"],
              "source_snapshot": snapshots[0] if snapshots else None}
    return out, counts


__all__ = ["select_positions_day"]
