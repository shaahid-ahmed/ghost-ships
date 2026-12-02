"""GS-06 Q1 coverage-qualified gaps on Spark: the partitioned run of the oracle.

Spark does the data-parallel work; nothing is collected to the driver except finished events
when a caller asks for them:

1. heard_at timeline: group receipts by (MMSI, second); several different valid fixes in one
   second are a conflict (heard, no position), identical fixes are one point.
2. Gaps: a window partitioned by MMSI and ordered by time pairs each heard point with the next
   one. No global sort; each vessel's timeline is processed where its partition lives.
3. Peer counts: every coverage bin of every silence, and the same bins shifted 1..N weeks back,
   is joined to positioned receipts in the same bin and latitude band, filtered by exact
   great-circle distance and by time strictly inside the (shifted) silence, then counted as
   distinct MMSIs excluding the focal vessel; the minimum over both endpoints is kept.
4. Decision: each gap's counts go to `coverage_gaps.decide_coverage`, the oracle's own function,
   so thresholds, rounding and state precedence are shared code, not a second implementation.

The latitude band is a conservative pre-filter: for any two points, the great-circle distance
is at least EARTH_M times the latitude difference in radians, so a peer within the radius of
a centre is always in the centre's band or an adjacent one. Exact parity with
`coverage_gaps.detect` is tested on every fixture (tests/test_coverage_gaps_spark.py).

Input: a DataFrame with columns mmsi, t (UTC epoch seconds), lat, lon; lat/lon may be null or
invalid (such receipts are still heard). Requires pyspark; imported lazily by callers.
"""
from __future__ import annotations

import json
import math

from ghost_ships.common.geo import EARTH_M, haversine_m
from ghost_ships.detectors import coverage_gaps as cg

INPUT_COLUMNS = ("mmsi", "t", "lat", "lon")
DISTANCE_MODES = ("builtin", "udf")
BAND_MARGIN = 1.001  # widen bands slightly so float rounding can never drop a true neighbour
EVENT_SCHEMA = "participant string, window_start string, status string, coverage_status string, event string"


def _valid_position(F):
    lat, lon = F.col("lat"), F.col("lon")
    return (lat.isNotNull() & lon.isNotNull() & ~F.isnan(lat) & ~F.isnan(lon)
            & lat.between(-90.0, 90.0) & lon.between(-180.0, 180.0))


def _haversine_col(F, lat1, lon1, lat2, lon2):
    """Same formula and constant as geo.haversine_m, as Spark built-in expressions."""
    p1, p2 = F.radians(lat1), F.radians(lat2)
    dp, dl = F.radians(lat2 - lat1), F.radians(lon2 - lon1)
    a = F.pow(F.sin(dp / 2), 2) + F.cos(p1) * F.cos(p2) * F.pow(F.sin(dl / 2), 2)
    return F.lit(2 * EARTH_M) * F.asin(F.sqrt(a))


def _point(s):
    return None if s is None else (float(s["lat"]), float(s["lon"]))


def heard_timeline(receipts):
    """(mmsi, t, pos struct|null, conflict) per heard second. Exposed for tests and profiling."""
    from pyspark.sql import functions as F

    missing = [c for c in INPUT_COLUMNS if c not in receipts.columns]
    if missing:
        raise ValueError("receipts DataFrame lacks column(s): " + ", ".join(missing))
    rx = receipts.select(F.col("mmsi").cast("string").alias("mmsi"), F.col("t").cast("long").alias("t"),
                         F.col("lat").cast("double").alias("lat"), F.col("lon").cast("double").alias("lon"))
    zero = lambda c: F.when(F.col(c) == 0.0, F.lit(0.0)).otherwise(F.col(c))  # -0.0 == 0.0, as in Python
    fix = F.when(_valid_position(F), F.struct(zero("lat").alias("lat"), zero("lon").alias("lon")))
    return (rx.groupBy("mmsi", "t").agg(F.collect_set(fix).alias("ps"))
            .select("mmsi", "t", F.when(F.size("ps") == 1, F.col("ps")[0]).alias("pos"),
                    (F.size("ps") > 1).alias("conflict"))), rx


def detect_spark(spark, receipts, cfg, *, window_start: int, window_end: int, available_days,
                 source_snapshot: str | None = None, distance: str = "builtin"):
    """Partitioned run. Returns a DataFrame of events (one JSON string per event, oracle schema).

    Arguments mean exactly what they mean for `coverage_gaps.detect`. `distance` selects the
    great-circle filter: Spark built-in expressions ("builtin", default) or a Python UDF that
    calls geo.haversine_m ("udf", bit-identical to the oracle; slower, kept for comparison).
    """
    from pyspark.sql import Window, functions as F, types as T

    p = cg._params(cfg)  # missing threshold fails closed before any Spark work
    if distance not in DISTANCE_MODES:
        raise ValueError(f"distance must be one of {DISTANCE_MODES}")
    bin_s = int(p["coverage_bin_minutes"] * 60)
    min_s = p["dark_gap_min_minutes"] * 60
    max_s = p["dark_gap_max_review_hours"] * 3600
    radius = p["coverage_radius_km"] * 1000
    weeks = int(p["coverage_baseline_days"]) // 7
    per_week = cg.WEEK_S // bin_s
    band_deg = math.degrees(radius / EARTH_M) * BAND_MARGIN
    chash = cg.config_hash(p)
    days = frozenset(available_days)

    heard, rx = heard_timeline(receipts)

    # 2. per-vessel successor, partitioned by MMSI (no global sort)
    w = Window.partitionBy("mmsi").orderBy("t")
    seq = heard.select("mmsi", "t", "pos", "conflict",
                       F.lead("t").over(w).alias("t2"), F.lead("pos").over(w).alias("pos2"),
                       F.lead("conflict").over(w).alias("conflict2"))
    gaps = seq.where(F.col("t2") - F.col("t") > F.lit(min_s))
    last = seq.where(F.col("t2").isNull())

    # 3. peer counts for gaps that need coverage evidence (both endpoints positioned, not long)
    need = gaps.where(F.col("pos").isNotNull() & F.col("pos2").isNotNull()
                      & (F.col("t2") - F.col("t") <= F.lit(max_s)))
    bins = (need.select(F.col("mmsi").alias("focal"), F.col("t").alias("t_start"),
                        F.col("t2").alias("t_end"), F.array("pos", "pos2").alias("centers"))
            .withColumn("k", F.explode(F.sequence(F.lit(0), F.lit(weeks))))
            .withColumn("b0", F.explode(F.sequence(
                F.expr(f"t_start div {bin_s}"), F.expr(f"(t_end + {bin_s - 1}) div {bin_s}") - 1)))
            .select("focal", "t_start", "k", "b0", "centers",
                    (F.col("b0") - F.col("k") * per_week).alias("bin"),
                    (F.col("t_start") - F.col("k") * cg.WEEK_S).alias("lo"),
                    (F.col("t_end") - F.col("k") * cg.WEEK_S).alias("hi")))
    probes = bins.select("focal", "t_start", "k", "b0", "bin", "lo", "hi",
                         F.posexplode("centers").alias("c", "center"))
    probes = probes.select("focal", "t_start", "k", "b0", "bin", "lo", "hi", "c",
                           F.col("center.lat").alias("clat"), F.col("center.lon").alias("clon"))
    keys = ["focal", "t_start", "k", "b0", "c"]

    peers = (rx.where(_valid_position(F))
             .select(F.col("mmsi").alias("peer"), F.col("t").alias("pt"),
                     F.col("lat").alias("plat"), F.col("lon").alias("plon"))
             .distinct()
             .withColumn("bin", F.expr(f"pt div {bin_s}"))
             .withColumn("band", F.floor(F.col("plat") / band_deg)))
    probe_bands = probes.withColumn("band", F.explode(F.array(
        *[F.floor(F.col("clat") / band_deg) + d for d in (-1, 0, 1)])))
    if distance == "udf":
        hav = F.udf(haversine_m, T.DoubleType())
        dist = hav("plat", "plon", "clat", "clon")
    else:
        dist = _haversine_col(F, F.col("plat"), F.col("plon"), F.col("clat"), F.col("clon"))
    hits = (probe_bands.join(peers, on=["bin", "band"])
            .where((F.col("peer") != F.col("focal")) & (F.col("pt") > F.col("lo"))
                   & (F.col("pt") < F.col("hi")) & (dist <= F.lit(radius)))
            .groupBy(*keys).agg(F.countDistinct("peer").alias("n")))
    per_bin = (probes.select(*keys).join(hits, on=keys, how="left")
               .groupBy("focal", "t_start", "k", "b0").agg(F.min(F.coalesce("n", F.lit(0))).alias("n")))
    by_k = (per_bin.groupBy("focal", "t_start", "k")
            .agg(F.sort_array(F.collect_list(F.struct("b0", "n"))).alias("bn"))
            .groupBy("focal", "t_start")
            .agg(F.map_from_entries(F.collect_list(F.struct(
                "k", F.transform("bn", lambda x: x["n"])))).alias("by_k")))
    closed = gaps.join(by_k, (gaps.mmsi == by_k.focal) & (gaps.t == by_k.t_start), "left")

    # 4. shared decision and event construction (executors run the oracle's functions)
    def closed_event(row):
        prev = (int(row["t"]), _point(row["pos"]), bool(row["conflict"]))
        nxt = (int(row["t2"]), _point(row["pos2"]), bool(row["conflict2"]))
        counts = row["by_k"]

        def peer_counts(k):
            if counts is None or k not in counts:
                raise ValueError(f"missing peer counts for {row['mmsi']} at {prev[0]} week {k}")
            return [int(x) for x in counts[k]]

        coverage, evidence = cg.decide_coverage(prev, nxt, p, peer_counts, window_start, window_end, days)
        return cg._event(row["mmsi"], prev, nxt, p, chash, source_snapshot, "final", coverage, evidence)

    def open_event(row):
        return cg.censored_event(row["mmsi"], (int(row["t"]), _point(row["pos"]), bool(row["conflict"])),
                                 p, chash, source_snapshot, window_end)

    def as_row(e):
        return (e["participants"][0], e["window_start"], e["status"], e["coverage_status"],
                json.dumps(e, sort_keys=True))

    events = (closed.select("mmsi", "t", "pos", "conflict", "t2", "pos2", "conflict2", "by_k")
              .rdd.map(closed_event)
              .union(last.where(F.lit(window_end) - F.col("t") > F.lit(min_s))
                     .select("mmsi", "t", "pos", "conflict").rdd.map(open_event))
              .filter(lambda e: e is not None)
              .map(as_row))
    return spark.createDataFrame(events, EVENT_SCHEMA)


def collect_events(df) -> list[dict]:
    """Bring a (small) event DataFrame to the driver in the oracle's order."""
    return sorted((json.loads(r["event"]) for r in df.select("event").collect()), key=cg.event_sort_key)


def receipts_frame(spark, receipts):
    """DataFrame from oracle Receipt objects (fixtures and bounded pilot windows)."""
    def num(v):
        try:
            return float(v)
        except (TypeError, ValueError):
            return None
    rows = [(str(r.mmsi), int(r.t), num(r.lat), num(r.lon)) for r in receipts]
    return spark.createDataFrame(rows, "mmsi string, t long, lat double, lon double")
