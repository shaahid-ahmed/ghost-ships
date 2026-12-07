"""GS-06 Q1 on Spark from raw days: same receipts, counts and events as the single-node oracle.

Synthetic NOAA-format days are written twice: .csv.zst for the oracle (q1_pilot streams them
through zstd) and plain .csv for Spark (local Spark has no native zstd codec; on YARN the runner
uploads the .zst files and Hadoop's codec decodes them). The days hold every awkward row the
oracle has a rule for: wrong width, blank line, bad MMSI, bad timestamp, a timestamp from another
day, an unusable position, a quoted comma, exact duplicates, a same-second conflict, a vessel that
is focal only through a row whose timestamp is invalid, and rows outside the margin.
"""
from __future__ import annotations

from collections import Counter
import csv
from importlib.util import find_spec
import hashlib
import io
import json
import os
from pathlib import Path
import random
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

from ghost_ships.detectors import coverage_gaps as cg  # noqa: E402
from ghost_ships.detectors import q1_pilot as q1  # noqa: E402
from ghost_ships.ingest.validation import HEADER  # noqa: E402
import q1_spark_yarn  # noqa: E402
import q1_yarn_parity  # noqa: E402

HAVE_SPARK = find_spec("pyspark") is not None and shutil.which("java") is not None
HAVE_ZSTD = shutil.which("zstd") is not None
EVAL = "2024-02-05"
BASELINE = ["2024-01-08", "2024-01-15", "2024-01-22", "2024-01-29"]
REGION = q1.Region("ny_bight", **q1.REGIONS["ny_bight"], margin_km=10.0)
CFG = q1.load_thresholds(ROOT / "configs/config.yaml")
LAT, LON = 40.5, -73.8  # inside the core box


def row(mmsi, ts, lat, lon, name="TEST"):
    r = dict.fromkeys(HEADER, "")
    r.update(mmsi=mmsi, base_date_time=ts, latitude=str(lat), longitude=str(lon), vessel_name=name, sog="0.1")
    return [r[c] for c in HEADER]


def hhmmss(s):
    return f"{s // 3600:02d}:{s % 3600 // 60:02d}:{s % 60:02d}"


def day_rows(day, seed):
    rnd = random.Random(seed)
    out = []
    peers = [f"36{n:07d}" for n in range(1, 10)]
    for s in range(6 * 3600, 18 * 3600, 300):  # peers near the focal endpoints all day, every day
        for i, p in enumerate(peers):
            out.append(row(p, f"{day} {hhmmss(s + i)}", round(LAT + 0.01 * rnd.random(), 5),
                           round(LON - 0.01 * rnd.random(), 5)))
    out.append(row("366000001", f"{day} 09:00:00", 30.0, -80.0))  # far away, never focal: dropped
    out.append(row("366000002", f"{day} 09:00:00", 40.15, -73.8))  # margin, not core: kept (near)
    if day == EVAL:
        focal = "367000001"
        for s in list(range(10 * 3600, 11 * 3600, 60)) + list(range(12 * 3600 + 1800, 13 * 3600, 60)):
            out.append(row(focal, f"{day} {hhmmss(s)}", LAT, LON))  # a 90-minute silence
        out.append(row(focal, f"{day} 05:00:00", 42.0, -70.0))  # focal, far away: kept
        out.append(row(focal, f"{day} 10:30:00", "abc", LON))  # unusable position: heard, kept
        out.append(row(focal, f"{day} 10:40:00", LAT, LON, name="SHIP, WITH COMMA"))
        out.append(row(focal, f"{day} 10:40:00", LAT, LON, name="SHIP, WITH COMMA"))  # exact duplicate
        out.append(row(peers[0], f"{day} 10:45:00", LAT, LON))
        out.append(row(peers[0], f"{day} 10:45:00", LAT + 0.002, LON))  # same-second conflict
        late = "367000002"  # focal only through a core row with an invalid timestamp
        out.append(row(late, f"{day} 25:00:00", LAT, LON))
        out.append(row(late, f"{day} 14:00:00", 42.0, -70.0))  # valid time, far: kept (focal)
        out.append(row("12345", f"{day} 10:00:00", LAT, LON))  # bad MMSI
        out.append(row("367000003", f"2024-02-06 00:00:01", LAT, LON))  # outside the source day
        out.append(["367000004", f"{day} 10:00:00"])  # wrong width
        out.append([])  # blank line
    rnd.shuffle(out)
    return out


def write_day(directory: Path, day, rows, header=True):
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    if header:
        w.writerow(HEADER)
    w.writerows(rows)
    plain = directory / f"ais-{day}.csv"
    plain.write_text(buf.getvalue())
    subprocess.run(["zstd", "-q", "-f", "-o", str(directory / f"ais-{day}.csv.zst"), str(plain)], check=True)
    return plain


def make_days(directory: Path, rows_for=day_rows):
    for i, d in enumerate([EVAL, *BASELINE]):
        write_day(directory, d, rows_for(d, i))


def receipt_key(m, t, lat, lon):
    return (str(m), int(t), lat, lon)


def spark_session():
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ["PYTHONPATH"] = os.pathsep.join(p for p in (str(ROOT / "src"), os.environ.get("PYTHONPATH", "")) if p)
    from pyspark.sql import SparkSession
    return (SparkSession.builder.master("local[2]").appName("gs06-q1-input")
            .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4").config("spark.ui.showConsoleProgress", "false")
            .getOrCreate())


class TestSpecChecks(unittest.TestCase):
    """No Spark needed: a spec that does not match the code or itself is refused."""

    def spec(self):
        hashes = {d: hashlib.sha256(d.encode()).hexdigest() for d in [EVAL, *BASELINE]}
        params = cg._params(CFG)
        return {"detector_version": cg.DETECTOR_VERSION, "config": params, "config_hash": cg.config_hash(params),
                "source_sha256": hashes, "source_snapshot": q1.source_snapshot_id(hashes),
                "eval_date": EVAL, "baseline_dates": BASELINE}

    def test_consistent_spec_passes(self):
        q1_spark_yarn.check_spec(self.spec())

    def test_tampering_is_refused(self):
        for change, msg in ((lambda s: s.update(detector_version="old"), "detector"),
                            (lambda s: s["config"].update(coverage_min_distinct_peers=99), "config_hash"),
                            (lambda s: s["source_sha256"].update({EVAL: "0" * 64}), "source_snapshot"),
                            (lambda s: s.update(baseline_dates=BASELINE[1:]), "one source hash")):
            s = self.spec()
            change(s)
            with self.assertRaisesRegex(ValueError, msg):
                q1_spark_yarn.check_spec(s)

    def test_window_matches_the_oracle_run(self):
        self.assertEqual(q1_spark_yarn.window(self.spec()),
                         (q1.epoch("2024-01-08 00:00:00"), q1.epoch("2024-02-06 00:00:00")))


@unittest.skipUnless(HAVE_SPARK and HAVE_ZSTD, "pyspark/java or zstd not installed")
class TestSparkInputParity(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = spark_session()
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)

    def plain(self):
        return [str(self.tmp / f"ais-{d}.csv") for d in sorted([EVAL, *BASELINE])]

    def run_both(self):
        from ghost_ships.detectors import q1_spark_input as qsi
        stats = {}
        want = q1.load_receipts(self.tmp / f"ais-{EVAL}.csv.zst",
                                [self.tmp / f"ais-{d}.csv.zst" for d in BASELINE], REGION, stats)
        df, got_stats, parsed = qsi.load_receipts_spark(self.spark, self.plain(), REGION, EVAL, BASELINE)
        got = [receipt_key(*r) for r in df.collect()]
        parsed.unpersist()
        oracle = q1_yarn_parity.oracle_counts({"input": stats})
        return Counter(receipt_key(r.mmsi, r.t, r.lat, r.lon) for r in want), Counter(got), oracle, got_stats

    def test_same_receipts_and_counts_as_the_oracle(self):
        make_days(self.tmp)
        want, got, oracle_stats, spark_stats = self.run_both()
        self.assertEqual(got, want)
        self.assertEqual(spark_stats, oracle_stats)
        # the fixtures really exercise each rule
        self.assertEqual(spark_stats["focal_vessels"], 12)  # 9 peers + 3 core vessels (one only via a bad time)
        self.assertEqual(spark_stats["rows_invalid_mmsi"], 1)
        self.assertEqual(spark_stats["rows_invalid_time"], 3)  # wrong width, blank line, hour 25
        self.assertEqual(spark_stats["rows_outside_source_date"], 1)
        self.assertIn(receipt_key("367000002", q1.epoch(f"{EVAL} 14:00:00"), 42.0, -70.0), got)
        self.assertIn(receipt_key("367000001", q1.epoch(f"{EVAL} 10:30:00"), None, None), got)
        self.assertEqual(got[receipt_key("367000001", q1.epoch(f"{EVAL} 10:40:00"), LAT, LON)], 3)  # track + 2 duplicates
        self.assertNotIn("366000001", {k[0] for k in got})

    def test_record_spanning_lines_fails_closed(self):
        make_days(self.tmp)
        rows = day_rows(BASELINE[0], 7) + [row("366000009", f"{BASELINE[0]} 09:00:00", LAT, LON, name="TWO\nLINES")]
        write_day(self.tmp, BASELINE[0], rows)
        with self.assertRaisesRegex(Exception, "not line-framed"):
            self.run_both()

    def test_repeated_header_fails_closed(self):
        make_days(self.tmp)
        write_day(self.tmp, BASELINE[1], [HEADER] + day_rows(BASELINE[1], 2))
        with self.assertRaisesRegex(ValueError, "exactly once per day"):
            self.run_both()

    def test_input_files_must_be_one_per_spec_day(self):
        from ghost_ships.detectors import q1_spark_input as qsi
        make_days(self.tmp)
        with self.assertRaisesRegex(ValueError, "one per day"):
            qsi.load_receipts_spark(self.spark, self.plain()[1:], REGION, EVAL, BASELINE)
        with self.assertRaisesRegex(ValueError, "daily file"):
            qsi.source_day("hdfs://nn/user/x/raw/day-2024-02-05.csv")


@unittest.skipUnless(HAVE_SPARK and HAVE_ZSTD, "pyspark/java or zstd not installed")
class TestYarnJobEndToEnd(unittest.TestCase):
    """The submitted job (local master) and the compare step against a real oracle run."""

    def test_job_reproduces_the_oracle_run_and_compare_accepts_it(self):
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp)
        raw = tmp / "raw"
        raw.mkdir()
        make_days(raw)
        hashes = {d: hashlib.sha256((raw / f"ais-{d}.csv.zst").read_bytes()).hexdigest() for d in [EVAL, *BASELINE]}
        summary = q1.run(raw / f"ais-{EVAL}.csv.zst", [raw / f"ais-{d}.csv.zst" for d in BASELINE], REGION, CFG,
                         available_days={EVAL, *BASELINE}, out_root=tmp / "gold", source_hashes=hashes)
        run_dir = Path(summary["run_dir"])
        self.assertGreater(summary["events_total"], 0)
        self.assertEqual(q1_yarn_parity.main(["spec", "--run", str(run_dir)]), 0)
        spec_path = run_dir / "q1_spec.json"

        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        out = tmp / "out"
        rc = q1_spark_yarn.main(["--spec", str(spec_path), "--input", str(raw), "--suffix", ".csv",
                                 "--output", out.as_uri(), "--summary", str(tmp / "s.json"),
                                 "--master", "local[2]", "--partitions", "4"])
        self.assertEqual(rc, 0)
        events = tmp / "events.jsonl"
        events.write_text("".join(p.read_text() for p in sorted((out / "events").glob("part-*"))))
        runner = {"hdfs_root": out.as_uri(), "source_snapshot": summary["source_snapshot"],
                  "spec_sha256": hashlib.sha256(spec_path.read_bytes()).hexdigest(),
                  "days": {d: {"sha256": h} for d, h in hashes.items()}}
        (tmp / "runner.json").write_text(json.dumps(runner))
        report = q1_yarn_parity.compare(run_dir, events, tmp / "s.json", tmp / "runner.json")
        self.assertEqual(report["checks"], {k: True for k in report["checks"]})
        self.assertTrue(report["ok"])
        self.assertEqual(report["events"]["yarn"], summary["events_total"])

        # the compare step is not a rubber stamp: one changed event fails it
        lines = events.read_text().splitlines()
        e = json.loads(lines[0])
        e["coverage_status"] = "tampered"
        events.write_text("\n".join([json.dumps(e, sort_keys=True)] + lines[1:]) + "\n")
        bad = q1_yarn_parity.compare(run_dir, events, tmp / "s.json", tmp / "runner.json")
        self.assertFalse(bad["ok"])
        self.assertFalse(bad["checks"]["identical_events"])
        self.assertEqual(bad["events"]["field_differences"], 1)


if __name__ == "__main__":
    unittest.main()
