"""Safety gates for the bounded GS-13 YARN/HDFS Parquet probe."""
import importlib.util
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
SCRIPT = ROOT / "scripts/capacity_probe.py"
spec = importlib.util.spec_from_file_location("capacity_probe", SCRIPT)
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)

ROOT = "hdfs://nyu-dataproc-m/user/sn4272_nyu_edu/ghost-ships/capacity/probe-20261128"


class CapacityProbeSafety(unittest.TestCase):
    def test_accepts_fresh_user_scoped_input_and_output(self):
        probe.validate_paths(ROOT, ROOT + "/raw/ais-2024-01-02.csv.zst",
                             ROOT + "/bronze-raw-strings", 7292731, "a" * 64)

    def test_rejects_unscoped_or_authorityless_output(self):
        for output in ("hdfs:///user/sn4272_nyu_edu/x", "hdfs://nyu-dataproc-m/ghost-ships/bronze",
                       ROOT + "/../other", ROOT + "/raw/ais-2024-01-02.csv.zst"):
            with self.subTest(output=output), self.assertRaises(ValueError):
                probe.validate_paths(ROOT, ROOT + "/raw/ais-2024-01-02.csv.zst",
                                     output, 7292731, "a" * 64)

    def test_rejects_bad_expected_count_and_source_digest(self):
        for count, digest in ((0, "a" * 64), (7292731, "wrong")):
            with self.subTest(count=count, digest=digest), self.assertRaises(ValueError):
                probe.validate_paths(ROOT, ROOT + "/raw/ais-2024-01-02.csv.zst",
                                     ROOT + "/bronze-raw-strings", count, digest)


if __name__ == "__main__":
    unittest.main()
