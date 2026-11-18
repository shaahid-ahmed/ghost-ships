"""Spark session factory. Import pyspark lazily so pure-python tests run anywhere."""
from __future__ import annotations


def get_spark(app: str = "ghost-ships", master: str | None = None):
    from pyspark.sql import SparkSession

    b = SparkSession.builder.appName(app)
    if master:
        b = b.master(master)
    return (
        b.config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
