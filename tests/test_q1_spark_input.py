"""GS-06 Q1 on Spark from raw days: same receipts, counts and events as the single-node oracle.

Synthetic NOAA-format days are written as .csv.zst and read by both sides: the oracle streams
them through zstd, the Spark tasks receive the same bytes, hash them and parse them. The days
hold every awkward record the oracle has a rule for: wrong width, blank line, bad MMSI, bad
timestamp, a timestamp from another day, an unusable position, a quoted comma, a quoted multi-line
field, a repeated header line, exact duplicates, a same-second conflict, a vessel that is focal only
through a record whose timestamp is invalid, and records outside the margin.

The comparator tests need no Spark: they feed `q1_yarn_parity.compare` a consistent synthetic run
and then each kind of false or missing evidence it must reject.
"""
from __future__ import annotations

from collections import Counter
import copy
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
DAYS = sorted([EVAL, *BASELINE])
REGION = q1.Region("ny_bight", **q1.REGIONS["ny_bight"], margin_km=10.0)
CFG = q1.load_thresholds(ROOT / "configs/config.yaml")
LAT, LON = 40.5, -73.8  # inside the core box


def row(mmsi, ts, lat, lon, name="TEST"):
    r = dict.fromkeys(HEADER, "")
    r.update(mmsi=mmsi, base_date_time=ts, latitude=str(lat), longitude=str(lon), vessel_name=name, sog="0.1")
    return [r[c] for c in HEADER]


def hhmmss(s):
    return f"{s // 3600:02d}:{s % 3600 // 60:02d}:{s % 60:02d}"


def day_rows(day, seed, name="TEST"):
    rnd = random.Random(seed)
    out = []
    peers = [f"36{n:07d}" for n in range(1, 10)]
    for s in range(6 * 3600, 18 * 3600, 300):  # peers near the focal endpoints all day, every day
        for i, p in enumerate(peers):
            out.append(row(p, f"{day} {hhmmss(s + i)}", round(LAT + 0.01 * rnd.random(), 5),
                           round(LON - 0.01 * rnd.random(), 5), name))
    out.append(row("366000001", f"{day} 09:00:00", 30.0, -80.0))  # far away, never focal: dropped
    out.append(row("366000002", f"{day} 09:00:00", 40.15, -73.8))  # margin, not core: kept (near)
    if day == BASELINE[1]:
        out.append(list(HEADER))  # a repeated header line is data to the oracle: a bad MMSI
    if day == EVAL:
        focal = "367000001"
        for s in list(range(10 * 3600, 11 * 3600, 60)) + list(range(12 * 3600 + 1800, 13 * 3600, 60)):
            out.append(row(focal, f"{day} {hhmmss(s)}", LAT, LON))  # a 90-minute silence
        out.append(row(focal, f"{day} 05:00:00", 42.0, -70.0))  # focal, far away: kept
        out.append(row(focal, f"{day} 10:30:00", "abc", LON))  # unusable position: heard, kept
        out.append(row(focal, f"{day} 10:40:00", LAT, LON, name="SHIP, WITH COMMA"))
        out.append(row(focal, f"{day} 10:40:00", LAT, LON, name="SHIP, WITH COMMA"))  # exact duplicate
        out.append(row(focal, f"{day} 10:41:30", LAT, LON, name="TWO\nLINES"))  # quoted multi-line field
        out.append(row(peers[0], f"{day} 10:45:00", LAT, LON))
        out.append(row(peers[0], f"{day} 10:45:00", LAT + 0.002, LON))  # same-second conflict
        late = "367000002"  # focal only through a core record with an invalid timestamp
        out.append(row(late, f"{day} 25:00:00", LAT, LON))
        out.append(row(late, f"{day} 14:00:00", 42.0, -70.0))  # valid time, far: kept (focal)
        out.append(row("12345", f"{day} 10:00:00", LAT, LON))  # bad MMSI
        out.append(row("367000003", "2024-02-06 00:00:01", LAT, LON))  # outside the source day
        out.append(["367000004", f"{day} 10:00:00"])  # wrong width
        out.append([])  # blank line
    rnd.shuffle(out)
    return out


def write_day(directory: Path, day, rows):
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(HEADER)
    w.writerows(rows)
    plain = directory / f"ais-{day}.csv"
    plain.write_text(buf.getvalue())
    subprocess.run(["zstd", "-q", "-f", "-o", str(directory / f"ais-{day}.csv.zst"), str(plain)], check=True)
    plain.unlink()


def make_days(directory: Path):
    for i, d in enumerate(DAYS):
        write_day(directory, d, day_rows(d, i))


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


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
        hashes = {d: hashlib.sha256(d.encode()).hexdigest() for d in DAYS}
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


class TestCompareIsNotARubberStamp(unittest.TestCase):
    """No Spark needed: every kind of false or missing evidence makes compare fail."""

    def setUp(self):
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp)
        self.tmp, self.run = tmp, tmp / "run-oracle"
        self.run.mkdir()
        hashes = {d: hashlib.sha256(("bytes of " + d).encode()).hexdigest() for d in DAYS}
        snapshot = q1.source_snapshot_id(hashes)
        oracle = {"detector_version": cg.DETECTOR_VERSION, "config_hash": "c" * 16, "source_snapshot": snapshot,
                  "receipts_loaded": 0, "events_total": 0,
                  "scope": {"eval_date": EVAL, "region": {"name": REGION.name, "south": REGION.south,
                                                          "west": REGION.west, "north": REGION.north,
                                                          "east": REGION.east, "margin_km": REGION.margin_km}},
                  "input": {"files": {f"ais-{d}.csv.zst": {"rows_read": 10, "rows_kept": 0} for d in DAYS},
                            "focal_vessels": 0, "rows_invalid_mmsi": 0, "rows_invalid_time": 0,
                            "rows_outside_source_date": 0, "source_sha256": hashes}}
        (self.run / "summary.json").write_text(json.dumps(oracle))
        (self.run / "events.jsonl").write_text("")
        (self.run / "q1_spec.json").write_text('{"spec": true}\n')
        spec_sha = sha(self.run / "q1_spec.json")
        root = "hdfs://nn/user/me/ghost-ships/q1-spark/run-x"
        paths = [f"{root}/raw/ais-{d}.csv.zst" for d in DAYS]
        consumed = {d: {"sha256": hashes[d], "bytes": 100, "decoder": "zstd-cli"} for d in DAYS}
        self.yarn = {"detector_version": cg.DETECTOR_VERSION, "config_hash": "c" * 16, "source_snapshot": snapshot,
                     "spec_sha256": spec_sha, "consumed_sources": consumed,
                     "consumed_sources_after_run": copy.deepcopy(consumed), "source_binding": "test",
                     "input": {"paths": paths, "input_partitions": 5}, "receipts": 0,
                     "stats": q1_yarn_parity.oracle_counts(oracle), "events_total": 0,
                     "events_by_status_coverage": {}, "application_id": "application_0_1", "master": "yarn",
                     "deploy_mode": "client", "spark_version": "3.5.3", "python": "3.11", "executors": {},
                     "shuffle_partitions": 64, "seconds": {}}
        self.runner = {"hdfs_root": root, "spec_sha256": spec_sha, "source_snapshot": snapshot,
                       "days": {d: {"sha256": hashes[d], "checks": list(q1_yarn_parity.RUNNER_CHECKS),
                                    "uploaded_as": f"{root}/raw/ais-{d}.csv.zst"} for d in DAYS}}

    def compare(self, yarn=None, runner=None):
        (self.tmp / "y.json").write_text(json.dumps(yarn or self.yarn))
        (self.tmp / "r.json").write_text(json.dumps(runner or self.runner))
        (self.tmp / "e.jsonl").write_text("")
        return q1_yarn_parity.compare(self.run, self.tmp / "e.jsonl", self.tmp / "y.json", self.tmp / "r.json")

    def test_consistent_run_passes(self):
        report = self.compare()
        self.assertTrue(report["ok"], report["checks"])

    def test_each_false_claim_is_rejected(self):
        d = BASELINE[0]
        cases = {
            "runner_record_consistent": [
                lambda y, r: r["days"][d].update(checks=[]),
                lambda y, r: r["days"][d].update(uploaded_as="file:///wrong"),
                lambda y, r: r["days"].pop(d),
                lambda y, r: r.update(hdfs_root="hdfs://nn/user/me/elsewhere"),
                lambda y, r: r.update(spec_sha256="0" * 64),
            ],
            "consumed_bytes_match_oracle_sources": [
                lambda y, r: y["consumed_sources"][d].update(sha256="0" * 64),
                lambda y, r: y.pop("consumed_sources"),
            ],
            "consumed_bytes_unchanged_during_run": [
                lambda y, r: y["consumed_sources_after_run"][d].update(sha256="1" * 64),
            ],
            "status_table_matches_events": [
                lambda y, r: y.update(events_by_status_coverage={"final/supported": 99}),
            ],
            "inputs_on_hdfs": [
                lambda y, r: y["input"].update(paths=[p.replace("hdfs://nn", "file://") for p in y["input"]["paths"]]),
            ],
            "same_spec": [lambda y, r: y.update(spec_sha256="0" * 64)],
            "event_count_recorded": [lambda y, r: y.update(events_total=3)],
            "same_input_counts": [lambda y, r: y["stats"].update(focal_vessels=1)],
        }
        for check, changes in cases.items():
            for i, change in enumerate(changes):
                with self.subTest(check=check, case=i):
                    y, r = copy.deepcopy(self.yarn), copy.deepcopy(self.runner)
                    change(y, r)
                    report = self.compare(y, r)
                    self.assertFalse(report["ok"])
                    self.assertFalse(report["checks"][check])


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

    def paths(self):
        return [str(self.tmp / f"ais-{d}.csv.zst") for d in DAYS]

    def test_same_receipts_counts_and_hashes_as_the_oracle(self):
        from ghost_ships.detectors import q1_spark_input as qsi
        make_days(self.tmp)
        stats = {}
        want = q1.load_receipts(self.tmp / f"ais-{EVAL}.csv.zst",
                                [self.tmp / f"ais-{d}.csv.zst" for d in BASELINE], REGION, stats)
        df, got_stats, sources, parsed = qsi.load_receipts_spark(self.spark, self.paths(), REGION, EVAL, BASELINE)
        got = Counter(receipt_key(*r) for r in df.collect())
        parsed.unpersist()
        self.assertEqual(got, Counter(receipt_key(r.mmsi, r.t, r.lat, r.lon) for r in want))
        self.assertEqual(got_stats, q1_yarn_parity.oracle_counts({"input": stats}))
        for d in DAYS:  # the hash of the bytes the task parsed is the file's hash
            p = self.tmp / f"ais-{d}.csv.zst"
            self.assertEqual(sources[d], {"sha256": sha(p), "bytes": p.stat().st_size, "decoder": "zstd-cli"})
        # the fixtures really exercise each rule
        self.assertEqual(got_stats["focal_vessels"], 12)  # 9 peers + 3 core vessels (one only via a bad time)
        self.assertEqual(got_stats["rows_invalid_mmsi"], 2)  # "12345" and the repeated header line
        self.assertEqual(got_stats["rows_invalid_time"], 3)  # wrong width, blank line, hour 25
        self.assertEqual(got_stats["rows_outside_source_date"], 1)
        self.assertIn(receipt_key("367000002", q1.epoch(f"{EVAL} 14:00:00"), 42.0, -70.0), got)
        self.assertIn(receipt_key("367000001", q1.epoch(f"{EVAL} 10:30:00"), None, None), got)
        self.assertIn(receipt_key("367000001", q1.epoch(f"{EVAL} 10:41:30"), LAT, LON), got)  # multi-line
        self.assertEqual(got[receipt_key("367000001", q1.epoch(f"{EVAL} 10:40:00"), LAT, LON)], 3)  # track + 2 dups
        self.assertNotIn("366000001", {k[0] for k in got})

    def test_truncated_day_fails_closed(self):
        from ghost_ships.detectors import q1_spark_input as qsi
        make_days(self.tmp)
        p = self.tmp / f"ais-{BASELINE[2]}.csv.zst"
        p.write_bytes(p.read_bytes()[: p.stat().st_size // 2])
        with self.assertRaisesRegex(Exception, "decoder failed|header differs"):  # oracle: same checks
            qsi.load_receipts_spark(self.spark, self.paths(), REGION, EVAL, BASELINE)

    def test_input_files_must_be_one_per_spec_day(self):
        from ghost_ships.detectors import q1_spark_input as qsi
        make_days(self.tmp)
        with self.assertRaisesRegex(ValueError, "one per day"):
            qsi.load_receipts_spark(self.spark, self.paths()[1:], REGION, EVAL, BASELINE)
        with self.assertRaisesRegex(ValueError, "daily file"):
            qsi.source_day("hdfs://nn/user/x/raw/ais-2024-02-05.csv")


@unittest.skipUnless(HAVE_SPARK and HAVE_ZSTD, "pyspark/java or zstd not installed")
class TestYarnJobEndToEnd(unittest.TestCase):
    """The submitted job (local master) against a real oracle run, and its source binding."""

    def setUp(self):
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.raw = self.tmp / "raw"
        self.raw.mkdir()
        make_days(self.raw)
        self.hashes = {d: sha(self.raw / f"ais-{d}.csv.zst") for d in DAYS}
        self.summary = q1.run(self.raw / f"ais-{EVAL}.csv.zst", [self.raw / f"ais-{d}.csv.zst" for d in BASELINE],
                              REGION, CFG, available_days=set(DAYS), out_root=self.tmp / "gold",
                              source_hashes=self.hashes)
        self.run_dir = Path(self.summary["run_dir"])
        self.assertGreater(self.summary["events_total"], 0)
        self.assertEqual(q1_yarn_parity.main(["spec", "--run", str(self.run_dir)]), 0)
        self.spec_path = self.run_dir / "q1_spec.json"

    def job(self, out):
        return q1_spark_yarn.main(["--spec", str(self.spec_path), "--input", str(self.raw),
                                   "--output", out.as_uri(), "--summary", str(self.tmp / "s.json"),
                                   "--master", "local[2]", "--partitions", "4"])

    def test_job_reproduces_the_oracle_run_and_compare_accepts_it(self):
        out = self.tmp / "out"
        self.assertEqual(self.job(out), 0)
        events = self.tmp / "events.jsonl"
        events.write_text("".join(p.read_text() for p in sorted((out / "events").glob("part-*"))))
        runner = {"hdfs_root": str(self.raw.parent), "source_snapshot": self.summary["source_snapshot"],
                  "spec_sha256": sha(self.spec_path),
                  "days": {d: {"sha256": h, "checks": list(q1_yarn_parity.RUNNER_CHECKS),
                               "uploaded_as": str(self.raw / f"ais-{d}.csv.zst")} for d, h in self.hashes.items()}}
        (self.tmp / "runner.json").write_text(json.dumps(runner))
        report = q1_yarn_parity.compare(self.run_dir, events, self.tmp / "s.json", self.tmp / "runner.json",
                                        allow_local=True)
        self.assertEqual(report["checks"], {k: True for k in report["checks"]})
        self.assertEqual(report["events"]["yarn"], self.summary["events_total"])
        self.assertEqual(report["consumed_sources"], {d: {"sha256": h, "bytes": (self.raw / f"ais-{d}.csv.zst").stat().st_size,
                                                          "decoder": "zstd-cli"} for d, h in self.hashes.items()})
        # without allow_local the same local run is not accepted as HDFS evidence
        self.assertFalse(q1_yarn_parity.compare(self.run_dir, events, self.tmp / "s.json",
                                                self.tmp / "runner.json")["checks"]["inputs_on_hdfs"])
        # one changed event fails it
        lines = events.read_text().splitlines()
        e = json.loads(lines[0])
        e["coverage_status"] = "tampered"
        events.write_text("\n".join([json.dumps(e, sort_keys=True)] + lines[1:]) + "\n")
        bad = q1_yarn_parity.compare(self.run_dir, events, self.tmp / "s.json", self.tmp / "runner.json",
                                     allow_local=True)
        self.assertFalse(bad["ok"])
        self.assertFalse(bad["checks"]["identical_events"])
        self.assertFalse(bad["checks"]["status_table_matches_events"])
        self.assertEqual(bad["events"]["field_differences"], 1)

    def test_job_refuses_bytes_that_differ_from_the_spec(self):
        # change only an unselected field (vessel name) after the spec was frozen: same receipts,
        # different bytes, so the job must stop before detecting or writing anything
        write_day(self.raw, BASELINE[0], day_rows(BASELINE[0], DAYS.index(BASELINE[0]), name="RENAMED"))
        self.assertNotEqual(sha(self.raw / f"ais-{BASELINE[0]}.csv.zst"), self.hashes[BASELINE[0]])
        out = self.tmp / "out"
        with self.assertRaisesRegex(ValueError, "differ from the spec's SHA-256"):
            self.job(out)
        self.assertFalse(out.exists())


EVAL2 = "2024-02-06"
LATE = "367000050"  # in the core only on the second evaluation day, far away on the first


@unittest.skipUnless(HAVE_SPARK and HAVE_ZSTD, "pyspark/java or zstd not installed")
class TestSeveralEvaluationDays(unittest.TestCase):
    """A month run: focal on ANY evaluation day keeps that vessel's receipts on EVERY evaluation day."""

    def setUp(self):
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        for i, d in enumerate(DAYS):
            rows = day_rows(d, i)
            if d == EVAL:
                rows.append(row(LATE, f"{d} 12:00:00", 42.0, -70.0))
            write_day(self.tmp, d, rows)
        write_day(self.tmp, EVAL2, day_rows(EVAL2, 9) + [row(LATE, f"{EVAL2} 12:00:00", LAT, LON)])
        self.evals = [EVAL, EVAL2]
        self.all_days = sorted([*BASELINE, *self.evals])

    def oracle(self, stats):
        return q1.load_receipts_window([self.tmp / f"ais-{d}.csv.zst" for d in self.evals],
                                       [self.tmp / f"ais-{d}.csv.zst" for d in BASELINE], REGION, stats)

    def test_pilot_wrapper_is_the_one_day_window(self):
        make_days(self.tmp)
        a, b = {}, {}
        one = q1.load_receipts(self.tmp / f"ais-{EVAL}.csv.zst", [self.tmp / f"ais-{d}.csv.zst" for d in BASELINE],
                               REGION, a)
        window = q1.load_receipts_window([self.tmp / f"ais-{EVAL}.csv.zst"],
                                         [self.tmp / f"ais-{d}.csv.zst" for d in BASELINE], REGION, b)
        self.assertEqual((one, a), (window, b))

    def test_spark_matches_the_oracle_over_several_evaluation_days(self):
        from ghost_ships.detectors import q1_spark_input as qsi
        spark = spark_session()
        self.addCleanup(spark.stop)
        stats = {}
        want = self.oracle(stats)
        df, got_stats, sources, parsed = qsi.load_receipts_spark(
            spark, [str(self.tmp / f"ais-{d}.csv.zst") for d in self.all_days], REGION, self.evals, BASELINE)
        got = Counter(receipt_key(*r) for r in df.collect())
        parsed.unpersist()
        self.assertEqual(got, Counter(receipt_key(r.mmsi, r.t, r.lat, r.lon) for r in want))
        self.assertEqual(got_stats, q1_yarn_parity.oracle_counts({"input": stats}))
        self.assertIn(receipt_key(LATE, q1.epoch(f"{EVAL} 12:00:00"), 42.0, -70.0), got)  # kept via EVAL2
        self.assertEqual({d: s["sha256"] for d, s in sources.items()},
                         {d: sha(self.tmp / f"ais-{d}.csv.zst") for d in self.all_days})

    def test_month_style_job_equals_the_oracle_detector(self):
        hashes = {d: sha(self.tmp / f"ais-{d}.csv.zst") for d in self.all_days}
        params = cg._params(CFG)
        snapshot = q1.source_snapshot_id(hashes)
        spec = {"eval_dates": self.evals, "baseline_dates": BASELINE, "available_days": self.all_days,
                "region": {"name": REGION.name, "south": REGION.south, "west": REGION.west,
                           "north": REGION.north, "east": REGION.east, "margin_km": REGION.margin_km},
                "source_sha256": hashes, "source_snapshot": snapshot,
                "files": {d: {"name": f"ais-{d}.csv.zst", "sha256": h} for d, h in hashes.items()},
                "detector_version": cg.DETECTOR_VERSION, "config": params, "config_hash": cg.config_hash(params)}
        spec_path = self.tmp / "spec.json"
        spec_path.write_text(json.dumps(spec))
        out = self.tmp / "out"
        rc = q1_spark_yarn.main(["--spec", str(spec_path), "--input", str(self.tmp), "--output", out.as_uri(),
                                 "--summary", str(self.tmp / "s.json"), "--master", "local[2]", "--partitions", "4"])
        self.assertEqual(rc, 0)
        got = sorted((json.loads(l) for p in sorted((out / "events").glob("part-*"))
                      for l in p.read_text().splitlines() if l.strip()), key=cg.event_sort_key)
        start, end = q1_spark_yarn.window(spec)
        self.assertEqual((start, end), (q1.epoch(f"{BASELINE[0]} 00:00:00"), q1.epoch(f"{EVAL2} 00:00:00") + 86400))
        want = cg.detect(self.oracle({}), CFG, window_start=start, window_end=end,
                         available_days=set(self.all_days), source_snapshot=snapshot)
        self.assertEqual(got, sorted(want, key=cg.event_sort_key))
        self.assertTrue(any(e["event_date"] == EVAL2 for e in got))
        summary = json.loads((self.tmp / "s.json").read_text())
        self.assertEqual(summary["eval_dates"], self.evals)


if __name__ == "__main__":
    unittest.main()
