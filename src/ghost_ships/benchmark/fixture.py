"""Run one local engine per fresh process and emit a synthetic parity report."""
import argparse
import hashlib
import json
import os
import tempfile
from contextlib import ExitStack

from .run import report, timed

ROWS = "(1,0,1),(1,10,2),(2,0,1),(3,0,1)"
QUERIES = {
    "coverage": ("SELECT cell, COUNT(DISTINCT vessel) FROM fixes GROUP BY cell",
                 [(1, 3), (2, 1)]),
    "intervals": ("""SELECT vessel, t, t-LAG(t) OVER (PARTITION BY vessel ORDER BY t)
                     FROM fixes""", [(1, 0, None), (1, 10, 10), (2, 0, None), (3, 0, None)]),
    "pairs": ("""SELECT a.vessel, b.vessel, a.t FROM fixes a JOIN fixes b
                 ON a.cell=b.cell AND a.t=b.t AND a.vessel<b.vessel""",
              [(1, 2, 0), (1, 3, 0), (2, 3, 0)]),
}


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def connect(engine, cores, memory_mb, stack):
    if engine == "duckdb":
        import duckdb
        db = duckdb.connect(config={"threads": cores, "memory_limit": f"{memory_mb}MiB"})
        stack.callback(db.close)
        return duckdb.__version__, lambda sql: db.execute(sql).fetchall()

    from pyspark.sql import SparkSession
    warehouse = stack.enter_context(tempfile.TemporaryDirectory())
    spark = (SparkSession.builder.master(f"local[{cores}]")
             .appName("GS11 synthetic parity")
             .config("spark.driver.memory", f"{memory_mb}m")
             .config("spark.sql.warehouse.dir", warehouse)
             .config("spark.ui.enabled", "false").getOrCreate())
    stack.callback(spark.stop)
    if spark.sparkContext.master != f"local[{cores}]":
        raise ValueError("Expected a fresh local Spark process")
    heap = spark.sparkContext._jvm.java.lang.Runtime.getRuntime().maxMemory()
    if heap > memory_mb * 1024**2:
        raise ValueError("Spark heap exceeds requested budget")
    return spark.version, lambda sql: [tuple(row) for row in spark.sql(sql).collect()]


def run(engine, cores, memory_mb, repetitions):
    if engine not in ("duckdb", "spark") or min(cores, memory_mb) <= 0 or repetitions < 3:
        raise ValueError("Require a local engine, positive budgets and at least three repetitions")
    result = dict(status="failed", synthetic=True, engine=engine, cores=cores,
                  memory_mb=memory_mb, repetitions=repetitions, input_hash=digest(ROWS),
                  input_rows=4, workloads={})
    try:
        with ExitStack() as stack:
            connection, result["startup_seconds"] = timed(connect, engine, cores, memory_mb, stack)
            result["version"], execute = connection
            view = "CREATE TEMP VIEW fixes AS SELECT * FROM (VALUES " + ROWS + ") AS v(vessel,t,cell)"
            _, result["setup_seconds"] = timed(execute, view)
            for name, (sql, expected) in QUERIES.items():
                first, duration = timed(execute, sql)
                if sorted(first) != sorted(expected):
                    raise ValueError(f"{name} first execution parity failed")
                metadata = dict(workload=name, sql_hash=digest(sql), output_hash=digest(sorted(first)))
                trial = report(lambda: execute(sql), expected, repetitions=repetitions, metadata=metadata)
                trial["first_execution_seconds"] = duration
                result["workloads"][name] = trial
        if all(item["status"] == "ok" for item in result["workloads"].values()):
            result["status"] = "ok"
    except Exception as error:
        result["error"] = f"{type(error).__name__}: {error}"
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("engine", choices=["duckdb", "spark"])
    for option in ("cores", "memory-mb", "repetitions"):
        parser.add_argument("--" + option, type=int, required=True)
    result = run(**vars(parser.parse_args()))
    print(json.dumps(result, sort_keys=True, allow_nan=False))
    return int(result["status"] != "ok")


if __name__ == "__main__":
    raise SystemExit(main())
