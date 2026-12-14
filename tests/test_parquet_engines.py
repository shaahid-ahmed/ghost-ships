import os
import unittest
from ghost_ships.benchmark.parquet import compare


class Parquet(unittest.TestCase):
    @unittest.skipUnless(os.environ.get("GS11_TEST_PARQUET"), "optional GS-05 synthetic fixture")
    def test_cross_engine(self):
        result = compare(os.environ["GS11_TEST_PARQUET"])
        self.assertEqual(result["count"], 3)
        self.assertEqual(result["duckdb_sha256"], result["spark_sha256"])
