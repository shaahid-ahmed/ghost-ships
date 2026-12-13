"""GS-05 optional suites must actually run in required hosted jobs."""
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]


class LakeCiContractTests(unittest.TestCase):
    def test_spark_silver_suite_is_in_spark_job(self):
        make = (ROOT / "Makefile").read_text()
        spark_target = make.split("test-spark:", 1)[1].split("\n\nsync-check:", 1)[0]
        self.assertIn("tests.test_lake_silver_spark", spark_target)
        self.assertIn("tests.test_lake_silver_day", spark_target)

    def test_distributed_planner_suite_is_in_parquet_job(self):
        workflow = (ROOT / ".github/workflows/checks.yml").read_text()
        parquet_job = workflow.split("  parquet-pilot:", 1)[1]
        self.assertIn("tests.test_lake_distributed_day", parquet_job)


if __name__ == "__main__":
    unittest.main()
