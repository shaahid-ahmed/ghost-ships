"""Coverage grid on Spark: the same distinct-vessel counts as the two MapReduce jobs.

Reads plain-text NOAA daily CSVs (one row per line), tags each line with its file so the
source day is known, applies the shared row rules (coverage_grid.line_key) on executors, then
`groupBy(cell, bin).agg(countDistinct(mmsi))`. The MapReduce version does the same work as an
explicit dedup job followed by a count job; tests require identical rows.
"""
from __future__ import annotations

from ghost_ships.detectors import coverage_grid as g

KEY_SCHEMA = "outcome string, cell_lat long, cell_lon long, bin long, mmsi string"


def parsed(spark, paths, cell_deg, bin_minutes):
    """One row per physical line: its outcome and, when kept, its (cell, bin, mmsi) key."""
    from pyspark.sql import functions as F

    cell_deg, bin_s = g.params(cell_deg, bin_minutes)
    lines = spark.read.text(list(map(str, paths))).select(F.input_file_name().alias("src"), "value")

    def keys(rows):
        days = {}
        for row in rows:
            src = row["src"]
            day = days.get(src) or days.setdefault(src, g.source_date_of(src))
            outcome, key = g.line_key(row["value"], day, cell_deg, bin_s)
            yield (outcome, *key) if key else (outcome, None, None, None, None)

    return spark.createDataFrame(lines.rdd.mapPartitions(keys), KEY_SCHEMA)


def grid(spark, paths, cell_deg, bin_minutes):
    """(grid DataFrame [cell_lat, cell_lon, bin, vessels], outcome DataFrame [outcome, rows])."""
    from pyspark.sql import functions as F

    rows = parsed(spark, paths, cell_deg, bin_minutes).cache()
    cells = (rows.where(F.col("outcome") == "keyed")
             .groupBy("cell_lat", "cell_lon", "bin")
             .agg(F.countDistinct("mmsi").alias("vessels")))
    outcomes = rows.groupBy("outcome").agg(F.count(F.lit(1)).alias("rows"))
    return cells, outcomes


def collect_grid(cells) -> dict:
    return {(r["cell_lat"], r["cell_lon"], r["bin"]): r["vessels"] for r in cells.collect()}
