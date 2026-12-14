"""Compare complete bounded Parquet rows against an independent Arrow read."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path


def canonical(rows):
    def encode(value):
        if isinstance(value, datetime):
            # Spark collects timestamps in the Python process local timezone.
            return value.astimezone(timezone.utc).isoformat(timespec="microseconds")
        raise TypeError(type(value).__name__)

    return sorted(json.dumps(dict(row), sort_keys=True, default=encode, allow_nan=False)
                  for row in rows)


def compare(filename):
    import duckdb
    import pyarrow.parquet as pq
    from pyspark.sql import SparkSession

    path = str(Path(filename).resolve(strict=True))
    expected = canonical(pq.ParquetFile(path).read().to_pylist())
    with duckdb.connect() as db:
        cursor = db.execute("SELECT * FROM read_parquet(?)", [path])
        names = [column[0] for column in cursor.description]
        duck = canonical(dict(zip(names, row)) for row in cursor.fetchall())
    spark = SparkSession.builder.master("local[1]").appName("GS11 Parquet parity").getOrCreate()
    try:
        frame = spark.read.parquet(path)
        actual = canonical(row.asDict(recursive=True) for row in frame.collect())
    finally:
        spark.stop()
    if expected != duck or expected != actual:
        raise ValueError("Full-row Parquet parity failed")
    result = {"count": len(expected), "columns": len(names)}
    for engine, rows in (("duckdb", duck), ("spark", actual)):
        result[engine + "_sha256"] = hashlib.sha256(json.dumps(rows).encode()).hexdigest()
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file")
    print(json.dumps(compare(parser.parse_args().file), sort_keys=True))
