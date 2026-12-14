"""Bounded Python-reference / local-Spark measurements of the actual GS-06 detector."""
import argparse
import hashlib
import json
from pathlib import Path
import re

from ghost_ships.detectors import coverage_gaps as cg
from .run import report, timed


def _canonical(rows):
    return sorted(json.dumps(row, sort_keys=True, allow_nan=False, separators=(",", ":")) for row in rows)


def input_hash(receipts):
    rows = [dict(mmsi=r.mmsi, t=r.t, lat=r.lat, lon=r.lon) for r in receipts]
    return hashlib.sha256(json.dumps(_canonical(rows)).encode()).hexdigest()


def _python(receipts, cfg, **scope):
    return cg.detect(receipts, cfg, **scope)


def run(receipts, cfg, *, engine, population, source_snapshot, window_start,
        window_end, available_days, max_rows, repetitions, spark=None):
    """Materialize and compare complete event dictionaries, including unknowns.

    Oracle generation is outside the timer, and primes the Python code path.
    These are warm computation measurements on already-loaded bounded inputs;
    neither engine startup nor source-file I/O is included in the repeated timer.
    """
    if engine not in {"python", "spark"} or population not in {"synthetic", "development"}:
        raise ValueError("Choose a supported engine and an explicitly non-holdout population")
    if type(max_rows) is not int or max_rows < 1 or type(repetitions) is not int or repetitions < 3:
        raise ValueError("Positive row cap and at least three repetitions required")
    if not isinstance(source_snapshot, str) or not re.fullmatch("[0-9a-f]{64}", source_snapshot):
        raise ValueError("Source snapshot SHA-256 required")
    if type(window_start) is not int or type(window_end) is not int or window_end <= window_start:
        raise ValueError("Explicit increasing epoch-second bounds required")
    rows = []
    for r in receipts:
        if len(rows) >= max_rows:
            raise ValueError("Input exceeds the declared bounded row cap")
        rows.append(r)
    scope = dict(source_snapshot=source_snapshot, window_start=window_start,
                 window_end=window_end, available_days=sorted(set(available_days)))
    expected, oracle_s = timed(_python, rows, cfg, **scope)
    expected = _canonical(expected)
    metadata = dict(engine=engine, population=population, detector_version=cg.DETECTOR_VERSION,
                    input_rows=len(rows), input_sha256=input_hash(rows), source_snapshot=source_snapshot,
                    config_sha256=hashlib.sha256(json.dumps(cfg, sort_keys=True, allow_nan=False).encode()).hexdigest(),
                    scope=scope, output_sha256=hashlib.sha256(json.dumps(expected).encode()).hexdigest(),
                    timing_scope="warm detector computation plus full output collection/serialization",
                    full_event_parity=False, memory_limit_enforced=False)
    setup_s = 0.0
    if engine == "python":
        metadata.update(engine_version="stdlib reference", cores=1)
        workload = lambda: _canonical(_python(rows, cfg, **scope))
    else:
        from ghost_ships.detectors import coverage_gaps_spark as gs
        if spark is None or not re.fullmatch(r"local\[[1-9][0-9]*\]", spark.sparkContext.master):
            raise ValueError("A capped local Spark session is required; cluster runs are not authorized here")
        frame, setup_s = timed(gs.receipts_frame, spark, rows)
        metadata.update(engine_version=spark.version, master=spark.sparkContext.master,
                        driver_memory=spark.sparkContext.getConf().get("spark.driver.memory"))
        workload = lambda: _canonical(gs.collect_events(gs.detect_spark(spark, frame, cfg, **scope)))
    result = report(workload, expected, repetitions=repetitions, metadata=metadata)
    result["metadata"]["full_event_parity"] = result["status"] == "ok"
    result.update(oracle_seconds=oracle_s, input_setup_seconds=setup_s,
                  limits=["No source I/O or cold-cache measurement in the repeated timer.",
                          "Python oracle primes the reference path; no cold-start speedup claim.",
                          "Driver-only CPU/RSS; no executor/spill accounting or total-process memory cap.",
                          "Python reference versus Spark; this is not a DuckDB detector comparison."])
    return result


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("engine", choices=["python", "spark"])
    p.add_argument("input", help="Private synthetic/development receipt packet JSON")
    p.add_argument("--config", required=True)
    for name in ("max-rows", "max-bytes", "repetitions", "cores", "memory-mb"):
        p.add_argument("--"+name, type=int, required=True)
    a = p.parse_args(argv)
    if min(a.max_bytes, a.cores, a.memory_mb) <= 0 or (a.engine == "python" and a.cores != 1):
        p.error("Positive caps required; the Python reference uses one core")
    with Path(a.input).open("rb") as f:
        blob = f.read(a.max_bytes+1)
    if len(blob) > a.max_bytes:
        p.error("Input exceeds byte cap")
    packet = json.loads(blob)
    import yaml
    cfg = yaml.safe_load(Path(a.config).read_text())
    spark = None
    startup_s = 0.0
    if a.engine == "spark":
        from pyspark.sql import SparkSession
        def start():
            return (SparkSession.builder.master(f"local[{a.cores}]").appName("GS11 bounded Q1")
                    .config("spark.driver.memory", f"{a.memory_mb}m")
                    .config("spark.sql.shuffle.partitions", str(a.cores))
                    .config("spark.ui.enabled", "false").getOrCreate())
        spark, startup_s = timed(start)
    try:
        if spark is not None and spark.sparkContext._jvm.java.lang.Runtime.getRuntime().maxMemory() > a.memory_mb * 1024**2:
            raise ValueError("Spark driver heap exceeds requested budget")
        result = run((cg.Receipt(**r) for r in packet["receipts"]), cfg,
                     engine=a.engine, population=packet["population"],
                     source_snapshot=packet["source_snapshot"], window_start=packet["window_start"],
                     window_end=packet["window_end"], available_days=packet["available_days"],
                     max_rows=a.max_rows, repetitions=a.repetitions, spark=spark)
        result["startup_seconds"] = startup_s
        result["packet_sha256"] = hashlib.sha256(blob).hexdigest()
        print(json.dumps(result, sort_keys=True, allow_nan=False))
        return int(result["status"] != "ok")
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
