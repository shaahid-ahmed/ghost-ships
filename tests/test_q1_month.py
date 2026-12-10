"""GS-06 Q1 month run: template dates, download/hash/cross-check, and the report's checks. No Spark.

The Spark side of a month (several evaluation days, two-pass read) is tested against the oracle in
tests/test_q1_spark_input.py; here the laptop/cluster tooling around it is tested with a fake
downloader and synthetic events.
"""
from __future__ import annotations

import copy
import hashlib
import io
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

from ghost_ships.detectors import coverage_gaps as cg  # noqa: E402
from ghost_ships.detectors import q1_pilot as q1  # noqa: E402
from ghost_ships.detectors.coverage_gaps import Receipt  # noqa: E402
import q1_month as qm  # noqa: E402
import q1_yarn_parity as qp  # noqa: E402

CFG = q1.load_thresholds(ROOT / "configs/config.yaml")


def fake_opener(payload=b"compressed day", lie_about_length=False, served=None):
    class Resp(io.BytesIO):
        def __init__(self, data):
            super().__init__(data)
            self.headers = {"Content-Length": str(len(data) + (1 if lie_about_length else 0))}

        def __enter__(self):
            return self

        def __exit__(self, *a):
            self.close()

    def opener(req, timeout=None):
        if served is not None:
            served.append(req.full_url)
        return Resp(payload + req.full_url.encode())  # different bytes per day
    return opener


class TestTemplate(unittest.TestCase):
    def test_february_2024_uses_the_28_days_before_as_baseline(self):
        t = qm.make_template("2024-02", CFG)
        self.assertEqual(len(t["eval_dates"]), 29)  # leap year
        self.assertEqual((t["eval_dates"][0], t["eval_dates"][-1]), ("2024-02-01", "2024-02-29"))
        self.assertEqual(len(t["baseline_dates"]), 28)
        self.assertEqual((t["baseline_dates"][0], t["baseline_dates"][-1]), ("2024-01-04", "2024-01-31"))
        self.assertEqual(len(t["files"]), 57)
        self.assertEqual(t["available_days"], t["baseline_dates"] + t["eval_dates"])
        self.assertEqual(t["config_hash"], cg.config_hash(cg._params(CFG)))
        self.assertEqual(t["files"]["2024-02-05"]["name"], "ais-2024-02-05.csv.zst")
        self.assertEqual(t["region"]["margin_km"], 10.0)


class TestPrepare(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.template = qm.make_template("2024-02", CFG)
        patcher = mock.patch.object(qm.shutil, "disk_usage", return_value=mock.Mock(free=1 << 40))
        patcher.start()
        self.addCleanup(patcher.stop)

    def prepare(self, **kw):
        return qm.prepare(self.template, self.tmp, test_zstd=False, **kw)

    def test_hashes_every_day_and_reuses_local_files(self):
        local = self.tmp / "ais-2024-02-05.csv.zst"
        local.write_bytes(b"already here")
        served = []
        spec = self.prepare(opener=fake_opener(served=served))
        self.assertEqual(len(served), 56)
        self.assertEqual(spec["provenance"]["reused_local"], ["2024-02-05"])
        self.assertEqual(spec["source_sha256"]["2024-02-05"], hashlib.sha256(b"already here").hexdigest())
        self.assertEqual(spec["source_snapshot"], q1.source_snapshot_id(spec["source_sha256"]))
        self.assertEqual(sorted(spec["source_sha256"]), sorted(self.template["available_days"]))
        self.assertEqual(spec["kind"], "q1_month_spec")
        # the Spark job's own spec check accepts it
        import q1_spark_yarn
        q1_spark_yarn.check_spec(spec)
        self.assertEqual(q1_spark_yarn.eval_days(spec), self.template["eval_dates"])

    def test_known_hashes_are_cross_checked(self):
        (self.tmp / "ais-2024-01-08.csv.zst").write_bytes(b"validated bytes")
        good = {"source_sha256": {"2024-01-08": hashlib.sha256(b"validated bytes").hexdigest()}}
        spec = self.prepare(opener=fake_opener(), known=[good])
        self.assertEqual(spec["provenance"]["known_days_matched"], ["2024-01-08"])

    def test_a_day_that_differs_from_its_validated_hash_stops_everything(self):
        (self.tmp / "ais-2024-01-08.csv.zst").write_bytes(b"different bytes")
        bad = {"source_sha256": {"2024-01-08": hashlib.sha256(b"validated bytes").hexdigest()}}
        with self.assertRaisesRegex(ValueError, "differs from the earlier validated spec"):
            self.prepare(opener=fake_opener(), known=[bad])

    def test_short_download_is_never_kept(self):
        with mock.patch.object(qm.time, "sleep"), self.assertRaisesRegex(OSError, "server said"):
            self.prepare(opener=fake_opener(lie_about_length=True))
        self.assertEqual(sorted(p.name for p in self.tmp.iterdir()), [])

    def test_tampered_template_is_refused(self):
        self.template["config"]["coverage_min_distinct_peers"] = 1
        with self.assertRaisesRegex(ValueError, "config_hash"):
            self.prepare(opener=fake_opener())


def tiny_month_run(tmp: Path):
    """A consistent spec / events / job summary / runner record for a 2-day 'month' of synthetic data."""
    template = qm.make_template("2024-02", CFG)
    hashes = {d: hashlib.sha256(d.encode()).hexdigest() for d in template["available_days"]}
    spec = {k: v for k, v in template.items() if k not in ("kind", "files")}
    spec.update(kind="q1_month_spec", source_sha256=hashes, source_snapshot=q1.source_snapshot_id(hashes),
                files={d: {**f, "sha256": hashes[d]} for d, f in template["files"].items()},
                provenance={"method": "test", "downloaded": [], "reused_local": [],
                            "known_days_matched": ["2024-02-05"]})
    region = q1.Region(**{k: spec["region"][k] for k in ("name", "south", "west", "north", "east", "margin_km")})
    base = q1.epoch("2024-02-05 00:00:00")
    receipts = []
    for t in list(range(base + 36000, base + 39600, 60)) + list(range(base + 45000, base + 48000, 60)):
        receipts.append(Receipt("367000001", t, 40.5, -73.8))  # one 90-minute gap on Feb 5
    events = cg.detect(receipts, CFG, window_start=q1.epoch("2024-01-04 00:00:00"),
                       window_end=q1.epoch("2024-02-29 00:00:00") + 86400,
                       available_days=set(spec["available_days"]), source_snapshot=spec["source_snapshot"])
    spec_path = tmp / "spec.json"
    spec_path.write_text(json.dumps(spec))
    spec_sha = hashlib.sha256(spec_path.read_bytes()).hexdigest()
    root = "hdfs://nn/user/me/ghost-ships/q1-spark/month-a"
    paths = [f"{root}/raw/ais-{d}.csv.zst" for d in sorted(hashes)]
    consumed = {d: {"sha256": h, "bytes": 1, "decoder": "zstd-cli"} for d, h in hashes.items()}
    yarn = {"spec_sha256": spec_sha, "detector_version": cg.DETECTOR_VERSION, "config_hash": spec["config_hash"],
            "source_snapshot": spec["source_snapshot"], "consumed_sources": consumed,
            "consumed_sources_after_run": copy.deepcopy(consumed), "input": {"paths": paths, "input_partitions": 57},
            "events_total": len(events), "events_by_status_coverage": qp.status_table(events),
            "eval_dates": spec["eval_dates"], "application_id": "application_1_2", "master": "yarn",
            "spark_version": "3.5.3", "executors": {}, "shuffle_partitions": 64, "seconds": {},
            "receipts": len(receipts), "stats": {"days": {d: {"rows_read": 1, "rows_kept": 0} for d in hashes},
                                                 "focal_vessels": 1, "rows_invalid_mmsi": 0,
                                                 "rows_invalid_time": 0, "rows_outside_source_date": 0}}
    runner = {"hdfs_root": root, "spec_sha256": spec_sha, "source_snapshot": spec["source_snapshot"],
              "days": {d: {"sha256": h, "checks": list(qp.RUNNER_CHECKS),
                           "uploaded_as": f"{root}/raw/ais-{d}.csv.zst"} for d, h in hashes.items()}}
    return spec_path, events, yarn, runner, region


class TestReport(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.spec_path, self.events, self.yarn, self.runner, self.region = tiny_month_run(self.tmp)

    def report(self, events=None, yarn=None, runner=None):
        (self.tmp / "e.jsonl").write_text("".join(json.dumps(e) + "\n" for e in (events or self.events)))
        (self.tmp / "y.json").write_text(json.dumps(yarn or self.yarn))
        (self.tmp / "r.json").write_text(json.dumps(runner or self.runner))
        return qm.report(self.spec_path, self.tmp / "e.jsonl", self.tmp / "y.json", self.tmp / "r.json")

    def test_consistent_month_run_passes_and_counts_the_gap(self):
        rep = self.report()
        self.assertTrue(rep["ok"], rep["checks"])
        study = rep["in_study"]
        self.assertEqual(sum(study["final_by_coverage"].values()), 1)
        self.assertEqual(sum(study["per_day"]["2024-02-05"].values()), 1)
        self.assertEqual(len(study["per_day"]), 29)
        self.assertNotIn("367000001", json.dumps(rep))

    def test_inconsistent_runs_fail(self):
        d = "2024-02-05"
        cases = {
            "consumed_bytes_match_spec": lambda y, r, e: y["consumed_sources"][d].update(sha256="0" * 64),
            "consumed_bytes_unchanged_during_run": lambda y, r, e: y["consumed_sources_after_run"][d].update(sha256="1" * 64),
            "same_spec": lambda y, r, e: y.update(spec_sha256="0" * 64),
            "runner_record_consistent": lambda y, r, e: r["days"][d].update(checks=[]),
            "status_table_matches_events": lambda y, r, e: y.update(events_by_status_coverage={"final/supported": 9}),
            "events_bound_to_run": lambda y, r, e: e[0].update(config_hash="f" * 16),
            "all_month_days_evaluated": lambda y, r, e: y.update(eval_dates=y["eval_dates"][:-1]),
            "inputs_on_hdfs": lambda y, r, e: y["input"].update(paths=[p.replace("hdfs://nn", "file://")
                                                                       for p in y["input"]["paths"]]),
        }
        for check, change in cases.items():
            with self.subTest(check=check):
                y, r, e = copy.deepcopy(self.yarn), copy.deepcopy(self.runner), copy.deepcopy(self.events)
                change(y, r, e)
                rep = self.report(events=e, yarn=y, runner=r)
                self.assertFalse(rep["ok"])
                self.assertFalse(rep["checks"][check])

    def test_month_summary_agrees_with_the_pilot_summary_day_by_day(self):
        for day in ("2024-02-05", "2024-02-06"):
            s = q1.summarize(self.events, self.region, day)
            rows = qm.counted(self.events, self.region, day)
            self.assertEqual(len(rows), sum(s["final_by_coverage"].values()))


if __name__ == "__main__":
    unittest.main()
