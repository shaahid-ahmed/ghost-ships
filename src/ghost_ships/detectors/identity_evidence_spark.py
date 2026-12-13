"""GS-08 identity/position evidence on Spark: the MMSI-partitioned run of the reference.

Every GS-08 path (duplicates, same-time conflicts, positive-dt speed), the episode-bounded
persistence and the isolated-jump check depend only on one MMSI's rows. Spark therefore:

1. runs the run-wide fail-closed checks as aggregates: no duplicate ``source_row_key``, a
   single ``source_snapshot``, and one ``source_sha256`` per ``source_date``;
2. repartitions the silver-positions rows by MMSI and sorts within partitions, so each
   vessel's rows are processed where its partition lives (no global sort);
3. calls ``identity_evidence.check_identity_evidence`` on each vessel's rows on the
   executors. Validation, thresholds and decision rules are the reference's own code, not a
   second implementation; ``max_records_per_mmsi`` is enforced while each vessel's rows are
   buffered, so an oversized group fails before it is held in memory;
4. merges per-vessel results on the driver in MMSI order: concatenates every record
   list (including split_patterns), sums counts, and carries the run-constant
   metadata (detector, detector_version, config_hash, window, params, limitations)
   from a reference call on an empty batch, since those do not vary per vessel.

``tests/test_identity_evidence_spark.py`` checks the merged result equals the reference on
every scenario and a seeded random multi-vessel set, at several partition counts.

Limits, stated as they are:

- Input: ``positions_frame`` builds the DataFrame from rows held on the driver; it is a
  bounded loader for fixtures and probes (``max_rows`` required), not a lake reader. A
  persisted GS-05 ``silver/positions`` day is read by
  ``identity_evidence_silver.select_positions_day``, which returns a DataFrame already
  matching ``POSITION_SCHEMA``; that reader has not yet been run on a cluster.
- Output: per-vessel results are collected to the driver. No size limit for this has been
  measured; no full-day or larger run has been made on this path.
- Run-wide memory/disk use is not bounded by ``max_records_per_mmsi``, which bounds one
  vessel's buffer on an executor only.
- Local mode only (``local[2]`` in tests and the probe); no YARN/cluster run.
- Static-identity reporting needs bronze rows and stays in the reference.

Requires pyspark; imported lazily by callers.
"""
from __future__ import annotations

from ghost_ships.detectors.identity_evidence import IdentityParams, check_identity_evidence

POSITION_FIELDS = (
    "date", "source_date", "source_file", "source_sha256", "source_row_key", "source_snapshot",
    "schema_version", "mmsi", "event_time_utc", "longitude", "latitude", "sog_knots",
    "qc_flags", "same_time_conflict", "duplicate_multiplicity")
POSITION_SCHEMA = (
    "date string, source_date string, source_file string, source_sha256 string, "
    "source_row_key string, source_snapshot string, schema_version string, mmsi string, "
    "event_time_utc string, longitude double, latitude double, sog_knots double, "
    "qc_flags array<string>, same_time_conflict boolean, duplicate_multiplicity long")
_LISTS = ("duplicates", "conflicts", "speed_edges", "isolated_jumps", "multi_track",
          "split_patterns")


def positions_frame(spark, rows, *, max_rows: int):
    """DataFrame of silver/positions rows (docs/silver_positions_contract.md).

    Driver-side loader for fixtures and bounded probes only: the rows pass through the
    driver's memory before Spark sees them. ``max_rows`` is required and is enforced as
    rows are read, so the first row over the bound raises before anything reaches Spark.
    It is not a lake reader; a persisted ``silver/positions`` day is read by
    ``identity_evidence_silver.select_positions_day``.
    """
    if type(max_rows) is not int or max_rows < 1:
        raise ValueError("max_rows must be a positive integer")
    data = []
    for r in rows:
        if len(data) >= max_rows:
            raise ValueError(f"input has more than max_rows={max_rows} rows; "
                             "no DataFrame built")
        missing = [k for k in POSITION_FIELDS if k not in r]
        if missing:
            raise ValueError(f"silver position row missing {missing}")
        data.append(tuple(r[k] for k in POSITION_FIELDS))
    return spark.createDataFrame(data, POSITION_SCHEMA)


def per_vessel_results(rows, settings: dict, limit: int):
    """Yield (mmsi, result) per vessel from rows sorted by MMSI within a partition.

    The bound is enforced while buffering: the first row that would make one vessel's
    batch exceed ``limit`` raises before it is stored, so one huge MMSI group cannot fill
    executor memory first. No partial result is produced for that partition.
    """
    p = IdentityParams(**settings)
    current, batch = None, []
    for row in rows:
        rec = row.asDict()
        if rec["mmsi"] != current and batch:
            yield current, check_identity_evidence(batch, p, max_records=limit)
            batch = []
        current = rec["mmsi"]
        if len(batch) >= limit:
            raise ValueError(f"MMSI {current} has more than max_records_per_mmsi={limit} rows "
                             "in this run; no partial result")
        batch.append(rec)
    if batch:
        yield current, check_identity_evidence(batch, p, max_records=limit)


def _check_provenance(df) -> None:
    from pyspark.sql import functions as F
    agg = df.agg(F.count(F.lit(1)).alias("n"),
                 F.countDistinct("source_row_key").alias("keys"),
                 F.countDistinct("source_snapshot").alias("snapshots")).first()
    if agg["keys"] != agg["n"]:
        raise ValueError("duplicate source_row_key in input")
    if agg["snapshots"] > 1:
        raise ValueError("rows come from more than one source_snapshot; cross-snapshot lineage "
                         "is not defined, so they are never merged into one evidence window")
    multi = (df.groupBy("source_date").agg(F.countDistinct("source_sha256").alias("d"))
             .where(F.col("d") > 1).limit(1).count())
    if multi:
        raise ValueError("one source_date carries more than one source_sha256")


def check_identity_evidence_spark(df, params: IdentityParams, *, max_records_per_mmsi: int,
                                  num_partitions: int | None = None) -> dict:
    """Same result dict as ``check_identity_evidence`` over all rows of ``df``."""
    if not isinstance(params, IdentityParams):
        raise ValueError("params must be IdentityParams")
    if type(max_records_per_mmsi) is not int or max_records_per_mmsi < 1:
        raise ValueError("max_records_per_mmsi must be a positive integer")
    if num_partitions is not None and (type(num_partitions) is not int or num_partitions < 1):
        raise ValueError("num_partitions must be a positive integer")
    _check_provenance(df)
    settings = {k: getattr(params, k) for k in params.__dataclass_fields__}
    limit = max_records_per_mmsi

    parts = (df.repartition(num_partitions, "mmsi") if num_partitions
             else df.repartition("mmsi"))
    results = (parts.sortWithinPartitions("mmsi").rdd
               .mapPartitions(lambda rows: per_vessel_results(rows, settings, limit))
               .collect())

    template = check_identity_evidence([], params, max_records=1)
    merged = {k: [] for k in _LISTS}
    counts = dict.fromkeys(template["counts"], 0)
    snapshots = set()
    mmsis = [m for m, _ in results]
    if len(set(mmsis)) != len(mmsis):
        raise AssertionError("an MMSI was split across partitions")
    for _, res in sorted(results, key=lambda pair: pair[0]):
        for k in _LISTS:
            merged[k].extend(res[k])
        for k in counts:
            counts[k] += res["counts"][k]
        snapshots.update(res["source_snapshots"])
    merged_result = {**merged, "counts": counts, "source_snapshots": sorted(snapshots),
                     "detector": template["detector"], "detector_version": template["detector_version"],
                     "config_hash": template["config_hash"], "window": template["window"],
                     "params": template["params"], "limitations": template["limitations"]}
    if set(merged_result) != set(template):
        raise AssertionError("merged result keys differ from the reference result")
    return merged_result


__all__ = ["POSITION_FIELDS", "POSITION_SCHEMA", "positions_frame", "per_vessel_results",
           "check_identity_evidence_spark"]
