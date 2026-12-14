"""Check paired synthetic engine receipts before computing timing ratios."""
import argparse
from copy import deepcopy
import json
import math
from pathlib import Path
import re
from statistics import median

from .fixture import QUERIES
from .run import speedup


def _duration(value):
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise ValueError("Timing phases require finite nonnegative durations")


def _digest(value):
    if not isinstance(value, str) or not re.fullmatch("[0-9a-f]{64}", value):
        raise ValueError("Input, SQL and output hashes must be SHA-256")


def _validate(record):
    if record["status"] != "ok" or record["synthetic"] is not True:
        raise ValueError("Only successful synthetic fixture reports are comparable here")
    if not isinstance(record["version"], str) or not record["version"].strip():
        raise ValueError("Engine version is required")
    for key in ("cores", "memory_mb", "input_rows", "repetitions"):
        if type(record[key]) is not int or record[key] <= 0:
            raise ValueError("Explicit positive budgets, input count and repetitions required")
    if record["repetitions"] < 3:
        raise ValueError("At least three timed repetitions required")
    _digest(record["input_hash"])
    for key in ("startup_seconds", "setup_seconds"):
        _duration(record[key])
    if set(record["workloads"]) != set(QUERIES):
        raise ValueError("All fixture workloads are required")
    for trial in record["workloads"].values():
        if trial["status"] != "ok" or trial["repetitions"] != record["repetitions"]:
            raise ValueError("Every workload must succeed with the declared repetitions")
        timings = trial["timings"]
        if type(timings["count"]) is not int or timings["count"] < 0:
            raise ValueError("Materialized output count required")
        for field in ("sql_hash", "output_hash"):
            _digest(trial["metadata"][field])
        _duration(trial["first_execution_seconds"])
        _duration(timings["warmup_seconds"])
        samples = timings["seconds"]
        if not isinstance(samples, list) or len(samples) != record["repetitions"]:
            raise ValueError("Missing timed repetitions")
        for sample in samples:
            _duration(sample)
        if timings["median_seconds"] != median(samples) or timings["range_seconds"] != max(samples) - min(samples):
            raise ValueError("Reported median/range does not reproduce from samples")
        if median(samples) <= 0:
            raise ValueError("Positive median required for a ratio")


def compare(duckdb, spark):
    """Retain all source receipts, and withhold every ratio on any failed check.

    This validates receipt consistency, not the authenticity of a run. These
    four-row SQL fixtures are not detector workloads or evidence of scaling.
    """
    result = dict(status="blocked", engines={"duckdb": deepcopy(duckdb), "spark": deepcopy(spark)})
    try:
        if duckdb["engine"] != "duckdb" or spark["engine"] != "spark":
            raise ValueError("Provide one DuckDB report followed by one Spark report")
        for record in (duckdb, spark):
            _validate(record)
        for key in ("input_hash", "input_rows", "cores", "memory_mb", "repetitions"):
            if duckdb[key] != spark[key]:
                raise ValueError(f"Paired reports disagree on {key}")
        for name in QUERIES:
            a, b = duckdb["workloads"][name], spark["workloads"][name]
            for key in ("sql_hash", "output_hash"):
                if a["metadata"][key] != b["metadata"][key]:
                    raise ValueError(f"{name}: mismatched {key}")
            if a["timings"]["count"] != b["timings"]["count"]:
                raise ValueError(f"{name}: mismatched output count")
    except (KeyError, TypeError, ValueError) as exc:
        result["reason"] = f"{type(exc).__name__}: {exc}"
        return result
    result["status"] = "synthetic_comparison_only"
    result["workloads"] = {
        name: {"warm_median_ratio_duckdb_over_spark": speedup(
            duckdb["workloads"][name]["timings"]["median_seconds"],
            spark["workloads"][name]["timings"]["median_seconds"])}
        for name in QUERIES
    }
    result["limits"] = [
        "Four-row synthetic SQL fixtures, not detector or annual scaling results.",
        "First execution is not cold disk I/O; disk caches are uncontrolled.",
        "Matching memory settings are engine-managed caps, not whole-process memory equivalence.",
        "RSS is driver lifetime peak; executor, shuffle and spill metrics remain separate.",
    ]
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("duckdb")
    parser.add_argument("spark")
    args = parser.parse_args(argv)
    result = compare(json.loads(Path(args.duckdb).read_text()), json.loads(Path(args.spark).read_text()))
    # Preserve the failure explanation even if a malformed input had a nonfinite value.
    if result["status"] == "blocked":
        print(json.dumps({"status": "blocked", "reason": result["reason"]}, allow_nan=False))
        return 1
    print(json.dumps(result, sort_keys=True, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
