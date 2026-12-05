"""Coverage grid: Spark groupBy/countDistinct vs the MapReduce jobs vs the oracle, row for row.

Skipped without pyspark/Java (see requirements-dev.lock); runs in the spark-parity CI job.
"""
from importlib.util import find_spec
import os
from pathlib import Path
import shutil
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))

import test_coverage_grid as base  # noqa: E402  (module only; its TestCases are not re-run here)
from ghost_ships.detectors import coverage_grid as g  # noqa: E402
from ghost_ships.detectors import coverage_grid_local as mr  # noqa: E402

HAVE_SPARK = find_spec("pyspark") is not None and shutil.which("java") is not None


@unittest.skipUnless(HAVE_SPARK, "pyspark/Java not installed (pip install --require-hashes -r requirements-dev.lock)")
class TestCoverageGridSparkParity(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        os.environ["PYTHONPATH"] = os.pathsep.join(p for p in (str(ROOT / "src"), os.environ.get("PYTHONPATH", "")) if p)
        from pyspark.sql import SparkSession
        from ghost_ships.detectors import coverage_grid_spark as gs
        cls.gs = gs
        cls.spark = (SparkSession.builder.master("local[2]").appName("coverage-grid-parity")
                     .config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
                     .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "4")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def three_ways(self, days):
        with tempfile.TemporaryDirectory() as tmp:
            paths = [base.write(tmp, lines, day=day) for day, lines in days]
            want, want_outcomes = g.oracle([(p.name, lines) for p, (_, lines) in zip(paths, days)],
                                           base.CELL, base.BIN)
            mapreduce, _ = mr.run(paths, base.CELL, base.BIN, splits=3, reducers=2)
            cells, outcomes = self.gs.grid(self.spark, paths, base.CELL, base.BIN)
            spark = self.gs.collect_grid(cells)
            spark_outcomes = {r["outcome"]: r["rows"] for r in outcomes.collect()}
        return want, mapreduce, spark, want_outcomes, spark_outcomes

    def test_fixture_three_way_identical(self):
        want, mapreduce, spark, wo, so = self.three_ways([(base.DAY, base.FIXTURE)])
        self.assertEqual(mapreduce, want)
        self.assertEqual(spark, want)
        self.assertEqual(so, {k: v for k, v in wo.items() if v})

    def test_exact_decimal_boundaries_three_way_identical(self):
        want, mapreduce, spark, wo, so = self.three_ways([(base.DAY, base.BOUNDARY)])
        self.assertEqual({k[:2]: v for k, v in want.items()}, base.BOUNDARY_CELLS)
        self.assertEqual(mapreduce, want)
        self.assertEqual(spark, want)

    def test_random_two_day_data_three_way_identical(self):
        days = [(base.DAY, base.random_day(11)), ("2024-02-06", base.random_day(12, day="2024-02-06"))]
        want, mapreduce, spark, wo, so = self.three_ways(days)
        self.assertGreater(len(want), 100)
        self.assertEqual(mapreduce, want)
        self.assertEqual(spark, want)
        self.assertEqual(so, {k: v for k, v in wo.items() if v})


if __name__ == "__main__":
    unittest.main()
