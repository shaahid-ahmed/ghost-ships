"""The real-day check script on synthetic files: it must pass only when both paths agree."""
from __future__ import annotations

import copy
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

from tests import test_q1_silver_input as base  # noqa: E402

DAY = base.EVAL


def clean_rows(day):
    """A day with no row the two paths treat differently (real days had none)."""
    out = []
    for s in range(6 * 3600, 18 * 3600, 300):
        for i, p in enumerate(base.PEERS):
            out.append(base.row(p, f"{day} {base.hhmmss(s + i)}", round(base.LAT + 0.001 * i, 5),
                                round(base.LON - 0.001 * i, 5)))
    for s in list(range(10 * 3600, 11 * 3600, 60)) + list(range(12 * 3600 + 1800, 13 * 3600, 60)):
        out.append(base.row(base.FOCAL, f"{day} {base.hhmmss(s)}", base.LAT, base.LON))
    out.append(base.row(base.FOCAL, f"{day} 10:30:30", "abc", base.LON))  # heard, no position
    out.append(base.row(base.FOCAL, f"{day} 05:00:00", 42.0, -70.0))  # focal, far: kept
    out.append(base.row("366000001", f"{day} 09:00:00", 30.0, -80.0))  # far, not focal: dropped
    out.append(base.row("366000002", f"{day} 09:00:00", 40.15, -73.8))  # margin: kept
    return out


@unittest.skipUnless(base.HAVE_SPARK and base.HAVE_ZSTD, "pyspark, java and zstd required")
class TestRealCheck(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        os.environ["PYTHONPATH"] = os.pathsep.join(
            p for p in (str(ROOT / "src"), os.environ.get("PYTHONPATH", "")) if p)
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[2]").appName("gs06-q1-silver-real-check-test")
                     .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "4").config("spark.ui.showConsoleProgress", "false")
                     .getOrCreate())
        import q1_silver_real_check
        cls.check = q1_silver_real_check

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)

    def publish(self, rows_fn, mutate=None):
        """Raw file plus GS-05's own heard_at projection of it, written as Parquet."""
        raw = base.write_day(self.tmp, DAY, rows_fn(DAY))
        digest = base.sha(raw)
        snapshot = "a" * 64
        rows = base.silver_heard_at(raw, DAY, snapshot)
        if mutate:
            rows = copy.deepcopy(rows)
            mutate(rows)
        from datetime import datetime, timezone
        names = [n for n, _ in base.qs.HEARD_AT_SCHEMA]
        data = [tuple(datetime.strptime(r[n], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
                      if n == "event_time_utc" else r[n] for n in names) for r in rows]
        ddl = ", ".join(f"{n} {t}" for n, t in base.qs.HEARD_AT_SCHEMA)
        out = self.tmp / "heard_at"
        self.spark.createDataFrame(data, ddl).write.parquet(str(out))
        return dict(heard_at=str(out), raw="file://" + str(raw), day=DAY,
                    source_sha256=digest, source_snapshot=snapshot)

    def run_check(self, **kw):
        return self.check.run(self.spark, **kw)

    def test_clean_day_passes(self):
        rec = self.run_check(**self.publish(clean_rows))
        self.assertEqual(rec["status"], "passed", rec)
        self.assertTrue(all(rec["checks"].values()))
        self.assertEqual(rec["silver_receipts"], rec["raw_receipts"])
        self.assertGreater(rec["silver_receipts"], 0)
        self.assertEqual(rec["raw_only"]["rows"] + rec["silver_only"]["rows"], 0)
        self.assertNotIn(base.FOCAL, json.dumps(rec))  # aggregate only: no vessel identifiers

    def test_hazard_day_reports_not_hides_the_documented_difference(self):
        """The pilot hazards include a vessel focal only through an outside-day row."""
        rec = self.run_check(**self.publish(base.day_rows))
        self.assertEqual(rec["status"], "differences")
        self.assertTrue(rec["checks"]["receipts_identical"])  # that vessel has no usable receipt
        self.assertFalse(rec["checks"]["raw_rows_all_usable"])
        self.assertFalse(rec["checks"]["focal_vessels_equal"])

    def test_receipt_differences_are_counted(self):
        def extra(day):
            return clean_rows(day) + [base.row("367000010", f"{day} 11:00:00", " 40.5", base.LON)]
        rec = self.run_check(**self.publish(extra))
        self.assertEqual(rec["status"], "differences")
        self.assertEqual(rec["raw_only"], {"rows": 1, "positioned": 1, "unpositioned": 0})
        self.assertEqual(rec["silver_only"]["rows"], 0)

    def test_wrong_declared_source_is_not_passed(self):
        kw = self.publish(clean_rows)
        for field in ("source_sha256", "source_snapshot"):
            rec = self.run_check(**{**kw, field: "0" * 64})
            self.assertEqual(rec["status"], "differences", field)
            self.assertFalse(rec["checks"][f"{field}_matches"], field)

    def test_contract_violation_fails_the_run(self):
        def forge(rows):
            rows[0]["schema_version"] = "forged"
        rec = self.run_check(**self.publish(clean_rows, forge))
        self.assertEqual(rec["status"], "failed")
        self.assertIn("violate the contract", rec["error"])
        self.assertNotIn("silver_receipts", rec)

    def test_main_writes_the_record_and_exit_code(self):
        kw = self.publish(clean_rows)
        out = self.tmp / "rec.json"
        argv = ["--heard-at", kw["heard_at"], "--raw", kw["raw"], "--day", DAY,
                "--source-sha256", kw["source_sha256"], "--source-snapshot", kw["source_snapshot"],
                "--out", str(out)]
        from pyspark.sql import SparkSession
        orig = SparkSession.stop
        SparkSession.stop = lambda self_: None  # main stops its session; keep the shared one
        try:
            self.assertEqual(self.check.main(argv), 0)
            self.assertEqual(json.loads(out.read_text())["status"], "passed")
            self.assertEqual(self.check.main(argv[:-5] + ["0" * 64] + argv[-4:]), 3)
            self.assertEqual(json.loads(out.read_text())["status"], "differences")
        finally:
            SparkSession.stop = orig

if __name__ == "__main__":
    unittest.main()
