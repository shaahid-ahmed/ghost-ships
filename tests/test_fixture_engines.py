import importlib.util
import os
import unittest
from ghost_ships.benchmark.fixture import run


class Engines(unittest.TestCase):
    def test_invalid_caps(self):
        with self.assertRaises(ValueError):
            run("duckdb", 0, 512, 3)

    @unittest.skipUnless(importlib.util.find_spec("duckdb"), "optional DuckDB")
    def test_duck(self):
        self.check_engine("duckdb")

    @unittest.skipUnless(importlib.util.find_spec("pyspark") and os.getenv("JAVA_HOME"), "local Spark")
    def test_spark(self):
        self.check_engine("spark")

    def check_engine(self, engine):
        result = run(engine, 1, 1024, 3)
        self.assertEqual(result["status"], "ok", result)
        self.assertEqual(len(result["workloads"]), 3)
        for item in result["workloads"].values():
            self.assertEqual(len(item["timings"]["seconds"]), 3)
