"""Bounded, read-only Spark silver projection of one complete typed bronze day.

No archive attestation, HDFS write, manifest publication, H3, or quarantine writer.
The caller supplies a complete, immutable typed bronze source day and must verify
its source archive and snapshot separately. All grouping is across that DataFrame.
"""
from __future__ import annotations

from datetime import date
import re

from ghost_ships.ingest.validation import HEADER, classify
from ghost_ships.lake.bronze import adapt_row, stable_row_key



def _row_matches(row, source_date, source_sha256):
    """Worker-side check against the frozen physical row; never report raw values."""
    try:
        fields = [row["raw_" + name] for name in HEADER]
        if any(type(value) is not str for value in fields):
            return False
        expected = adapt_row(fields, source_date=source_date,
                             source_sha256=source_sha256, ordinal=row["source_ordinal"])
        if expected["disposition"] != "bronze" or row["disposition"] != "bronze":
            return False
        if (row["schema_version"] != expected["schema_version"] or
                row["mmsi"] != expected["raw"]["mmsi"] or
                row["qc_flags"] != expected["qc_flags"] or
                row["has_valid_position"] != (expected["position"] is not None)):
            return False
        for name in ("longitude", "latitude"):
            raw_value = row["raw_" + name]
            parsed = float(raw_value) if classify(name, raw_value) == "valid" else None
            if row["parsed_" + name] != parsed:
                return False
        sog = fields[HEADER.index("sog")]
        valid_sog = float(sog) if classify("sog", sog) == "valid" else None
        return row["parsed_sog"] == valid_sog
    except (ValueError, TypeError, KeyError, OverflowError, AttributeError):
        return False


def project_silver_day(bronze, *, source_date: str, source_sha256: str,
                       source_snapshot: str, max_records: int) -> dict:
    """Return ``heard_at`` and ``positions`` DataFrames, never writing or collecting rows.

    An action checks the complete bounded input and rejects forged provenance,
    repeated physical keys or typed/raw mismatches before returning any branch.
    The caller must supply an immutable complete-day input; max_records caps the
    *row count*, not bytes, runtime, or the input's archive verification.
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import (ArrayType, BooleanType, DoubleType, LongType,
                                   StringType, TimestampType)

    if type(max_records) is not int or max_records < 1:
        raise ValueError("max_records must be a positive integer")
    try:
        if date.fromisoformat(source_date).isoformat() != source_date:
            raise ValueError("source_date must be canonical YYYY-MM-DD")
    except (TypeError, ValueError) as exc:
        raise ValueError("source_date must be canonical YYYY-MM-DD") from exc
    stable_row_key(source_sha256, 1)
    if not isinstance(source_snapshot, str) or not re.fullmatch(r"[0-9a-f]{64}", source_snapshot):
        raise ValueError("source_snapshot must be a lowercase SHA-256 identifier")
    if bronze.sparkSession.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("Spark session timezone must be UTC")
    types = {**dict.fromkeys(("source_date", "source_file", "source_sha256",
                                "source_snapshot", "source_row_key", "schema_version",
                                "disposition", "mmsi"), StringType),
             "source_ordinal": LongType, "event_time_utc": TimestampType,
             "has_valid_position": BooleanType, "qc_flags": ArrayType,
             **dict.fromkeys(("parsed_longitude", "parsed_latitude", "parsed_sog"), DoubleType),
             **dict.fromkeys(("raw_" + field for field in HEADER), StringType)}
    present = {field.name: field.dataType for field in bronze.schema.fields}
    if any(name not in present or not isinstance(present[name], kind)
           for name, kind in types.items()):
        raise ValueError("typed bronze schema lacks frozen required fields or types")
    if bronze.limit(max_records + 1).count() > max_records:
        raise ValueError("bounded silver view exceeds max_records; no partial result")
    col = F.col
    file_name = f"ais-{source_date}.csv.zst"
    wrong_source = (col("source_date").isNull() | (col("source_date") != F.lit(source_date)) |
                    col("source_file").isNull() | (col("source_file") != F.lit(file_name)) |
                    col("source_sha256").isNull() | (col("source_sha256") != F.lit(source_sha256)) |
                    col("source_snapshot").isNull() | (col("source_snapshot") != F.lit(source_snapshot)) |
                    col("source_ordinal").isNull() | (col("source_ordinal") < 1) |
                    col("source_row_key").isNull() |
                    (col("source_row_key") != F.sha2(F.concat_ws(":", col("source_sha256"),
                                                               col("source_ordinal")), 256)))
    if bronze.filter(wrong_source).limit(1).count():
        raise ValueError("typed bronze row provenance differs from declared source")
    # Python UDF timestamps follow the host timezone even with a UTC Spark session.
    # Check timestamps on the JVM in the explicitly UTC Spark session instead.
    wrong_time = (col("event_time_utc").isNull() |
                  (F.date_format(col("event_time_utc"), "yyyy-MM-dd HH:mm:ss.SSSSSS") !=
                   F.concat(col("raw_base_date_time"), F.lit(".000000"))) |
                  (F.date_format(col("event_time_utc"), "yyyy-MM-dd") != F.lit(source_date)))
    if bronze.filter(wrong_time).limit(1).count():
        raise ValueError("typed bronze timestamp differs from raw source day")
    verified = F.udf(lambda row: _row_matches(row, source_date, source_sha256), BooleanType())
    inspect = F.struct(*[col(name).alias(name) for name in
                         ("source_ordinal", "disposition", "schema_version", "mmsi",
                          "event_time_utc", "qc_flags", "has_valid_position",
                          "parsed_longitude", "parsed_latitude", "parsed_sog") +
                         tuple("raw_" + name for name in HEADER)])
    if bronze.filter(~verified(inspect)).limit(1).count():
        raise ValueError("typed bronze row differs from frozen raw source")
    if bronze.groupBy("source_row_key").count().filter(col("count") > 1).limit(1).count():
        raise ValueError("duplicate physical source row key")

    raw_columns = ["raw_" + name for name in HEADER]
    multiples = bronze.groupBy(*raw_columns).agg(F.count(F.lit(1)).alias("duplicate_multiplicity"))
    grouped = bronze.join(multiples, raw_columns, "inner")
    fixes = (bronze.filter(col("has_valid_position"))
             .groupBy("mmsi", "event_time_utc")
             .agg(F.countDistinct(F.struct("parsed_longitude", "parsed_latitude"))
                  .alias("distinct_positions"))
             .select("mmsi", "event_time_utc",
                     (col("distinct_positions") > 1).alias("same_time_conflict")))
    grouped = grouped.join(fixes, ["mmsi", "event_time_utc"], "left")
    grouped = grouped.withColumn("same_time_conflict",
                                 F.coalesce(col("same_time_conflict"), F.lit(False)))
    base = [F.lit(source_date).alias("date"), col("source_date"), col("source_file"),
            col("source_sha256"), col("source_row_key"), col("source_snapshot"),
            col("schema_version"), col("mmsi"), col("event_time_utc")]
    common = [col("qc_flags"), col("same_time_conflict"), col("duplicate_multiplicity")]
    heard_at = grouped.select(*(base + [F.when(col("has_valid_position"), col("parsed_longitude"))
                                         .alias("longitude"),
                                         F.when(col("has_valid_position"), col("parsed_latitude"))
                                         .alias("latitude"), col("has_valid_position")] + common))
    positions = grouped.filter(col("has_valid_position")).select(
        *(base + [col("parsed_longitude").alias("longitude"),
                  col("parsed_latitude").alias("latitude"),
                  col("parsed_sog").alias("sog_knots")] + common))
    return {"heard_at": heard_at, "positions": positions}
