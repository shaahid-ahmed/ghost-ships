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


JAN_BASELINE = [f"2023-12-{d:02d}" for d in range(4, 32)]
JAN_EVAL = [f"2024-01-{d:02d}" for d in range(1, 32)]
CSV = "https://noaaocm.blob.core.windows.net/ais/csv2/csv"


class TestJanuaryTemplate(unittest.TestCase):
    """January 2024: its 28-day baseline is 2023-12-04..2023-12-31, published under csv2023/."""

    def test_january_baseline_is_late_december_2023_from_csv2023(self):
        t = qm.make_template("2024-01", CFG)
        self.assertEqual((t["baseline_dates"], t["eval_dates"]), (JAN_BASELINE, JAN_EVAL))
        self.assertEqual(t["available_days"], JAN_BASELINE + JAN_EVAL)
        self.assertEqual(t["files"]["2023-12-04"], {"name": "ais-2023-12-04.csv.zst",
                                                    "url": CSV + "2023/ais-2023-12-04.csv.zst"})
        self.assertEqual(t["files"]["2024-01-01"], {"name": "ais-2024-01-01.csv.zst",
                                                    "url": CSV + "2024/ais-2024-01-01.csv.zst"})
        self.assertEqual({d for d, f in t["files"].items() if "/csv2023/" in f["url"]}, set(JAN_BASELINE))
        qm.check_template_days(t)

    def test_february_template_is_unchanged(self):
        t = qm.make_template("2024-02", CFG)
        self.assertTrue(all(f["url"] == CSV + "2024/" + f["name"] for f in t["files"].values()))

    def test_a_longer_baseline_reaching_december_3_is_refused(self):
        cfg = copy.deepcopy(CFG)
        cfg["coverage_baseline_days"] = 29
        with self.assertRaisesRegex(ValueError, "baseline"):
            qm.make_template("2024-01", cfg)

    def test_evaluation_months_outside_2024_are_refused(self):
        for month in ("2023-12", "2023-01", "2025-01", "2024-13", "2024-1", "2024-01-01", None):
            with self.subTest(month=month), self.assertRaisesRegex(ValueError, "2024-MM"):
                qm.make_template(month, CFG)


class TestJanuaryPrepare(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.template = qm.make_template("2024-01", CFG)
        patcher = mock.patch.object(qm.shutil, "disk_usage", return_value=mock.Mock(free=1 << 40))
        self.disk = patcher.start()
        self.addCleanup(patcher.stop)

    def test_prepares_january_from_both_years(self):
        served = []
        spec = qm.prepare(self.template, self.tmp, test_zstd=False, opener=fake_opener(served=served))
        self.assertEqual(served, [qm.dl.file_url(d) for d in sorted(JAN_BASELINE + JAN_EVAL)])
        self.assertEqual(sorted(spec["source_sha256"]), JAN_BASELINE + JAN_EVAL)
        import q1_spark_yarn
        q1_spark_yarn.check_spec(spec)
        self.assertEqual(q1_spark_yarn.eval_days(spec), JAN_EVAL)

    def assert_refused(self, change, pattern):
        t = copy.deepcopy(self.template)
        change(t)
        served = []
        with self.assertRaisesRegex(ValueError, pattern):
            qm.prepare(t, self.tmp, test_zstd=False, opener=fake_opener(served=served))
        # refused before any disk or network work
        self.assertEqual((served, list(self.tmp.iterdir())), ([], []))
        self.disk.assert_not_called()

    def test_bad_templates_are_refused_before_any_download(self):
        def add_day(day, where="baseline_dates"):
            def change(t):
                t[where] = [day] + t[where] if where == "baseline_dates" else t[where] + [day]
                t["available_days"] = t["baseline_dates"] + t["eval_dates"]
                t["files"][day] = {"name": f"ais-{day}.csv.zst", "url": CSV + f"{day[:4]}/ais-{day}.csv.zst"}
            return change

        def set_file(day, **kw):
            return lambda t: t["files"][day].update(kw)

        def rekey(old, new):
            def change(t):
                t["files"][new] = t["files"].pop(old)
            return change

        cases = {
            "december 3": (add_day("2023-12-03"), "baseline_dates"),
            "january 1 2023": (add_day("2023-01-01"), "baseline_dates"),
            "2023 evaluation day": (add_day("2023-12-31", "eval_dates"), "eval_dates"),
            "2023 evaluation month": (lambda t: t.update(month="2023-12"), "2024-MM"),
            "malformed day key": (rekey("2024-01-05", "2024-1-05"), "missing"),
            "impossible day key": (lambda t: t["files"].update({"2024-02-30": {}}), "extra"),
            "2023 day at csv2024": (set_file("2023-12-10", url=CSV + "2024/ais-2023-12-10.csv.zst"), "URL for 2023-12-10"),
            "2024 day at csv2023": (set_file("2024-01-10", url=CSV + "2023/ais-2024-01-10.csv.zst"), "URL for 2024-01-10"),
            "foreign host": (set_file("2024-01-10", url="https://example.com/ais-2024-01-10.csv.zst"), "URL for 2024-01-10"),
            "name of another day": (set_file("2024-01-05", name="ais-2024-01-06.csv.zst"), "named"),
            "missing file entry": (lambda t: t["files"].pop("2023-12-20"), "missing"),
            "extra file entry": (lambda t: t["files"].update({"2024-02-01": {}}), "extra"),
            "dropped baseline day": (lambda t: t.update(available_days=t["available_days"][1:]), "available_days"),
            "29-day baseline with a matching hash": (lambda t: (t["config"].update(coverage_baseline_days=29),
                                                                t.update(config_hash=cg.config_hash(cg._params(t["config"])))),
                                                     "baseline"),
        }
        for name, (change, pattern) in cases.items():
            with self.subTest(case=name):
                self.assert_refused(change, pattern)


def new_year_receipts():
    """One vessel heard across New Year, then silent 00:30-02:00 on 2024-01-01 (a 90-minute gap)."""
    start = q1.epoch("2023-12-31 22:00:00")
    gap_start = q1.epoch("2024-01-01 00:30:00")
    return [Receipt("367000001", t, 40.5, -73.8)
            for t in list(range(start, gap_start + 1, 60)) + list(range(gap_start + 5400, gap_start + 9000, 60))]


class TestJanuaryEndToEnd(unittest.TestCase):
    def test_synthetic_january_run_spanning_new_year_counts_the_gap_on_january_1(self):
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp)
        spec_path, events, yarn, runner, region = tiny_month_run(tmp, "2024-01", new_year_receipts(), ())
        spec = json.loads(spec_path.read_text())
        self.assertEqual((spec["baseline_dates"][0], spec["eval_dates"][-1]), ("2023-12-04", "2024-01-31"))
        counted = qm.counted(events, region, "2024-01-01")
        self.assertEqual(len(counted), 1)
        self.assertEqual((counted[0]["window_start"], counted[0]["window_end"]),
                         ("2024-01-01T00:30:00Z", "2024-01-01T02:00:00Z"))
        (tmp / "e.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))
        (tmp / "y.json").write_text(json.dumps(yarn))
        (tmp / "r.json").write_text(json.dumps(runner))
        rep = qm.report(spec_path, tmp / "e.jsonl", tmp / "y.json", tmp / "r.json", mode="local_synthetic")
        for check in ("same_source_snapshot", "events_bound_to_run", "all_month_days_evaluated",
                      "every_event_accounted_once", "status_table_matches_events"):
            self.assertTrue(rep["checks"][check], check)
        self.assertEqual(sum(rep["in_study"]["per_day"]["2024-01-01"].values()), 1)
        self.assertEqual(len(rep["in_study"]["per_day"]), 31)
        self.assertNotIn("367000001", json.dumps(rep))


def tiny_month_receipts():
    base = q1.epoch("2024-02-05 00:00:00")
    return [Receipt("367000001", t, 40.5, -73.8)  # one 90-minute gap on Feb 5
            for t in list(range(base + 36000, base + 39600, 60)) + list(range(base + 45000, base + 48000, 60))]


def tiny_month_run(tmp: Path, month: str = "2024-02", receipts=None, known_days=("2024-02-05",)):
    """A consistent spec / events / job summary / runner record for a 2-day 'month' of synthetic data."""
    template = qm.make_template(month, CFG)
    hashes = {d: hashlib.sha256(d.encode()).hexdigest() for d in template["available_days"]}
    spec = {k: v for k, v in template.items() if k not in ("kind", "files")}
    spec.update(kind="q1_month_spec", source_sha256=hashes, source_snapshot=q1.source_snapshot_id(hashes),
                files={d: {**f, "sha256": hashes[d]} for d, f in template["files"].items()},
                provenance={"method": "test", "downloaded": [], "reused_local": [],
                            "known_days_matched": list(known_days)})
    region = q1.Region(**{k: spec["region"][k] for k in ("name", "south", "west", "north", "east", "margin_km")})
    receipts = tiny_month_receipts() if receipts is None else receipts
    events = cg.detect(receipts, CFG, window_start=q1.epoch(spec["baseline_dates"][0] + " 00:00:00"),
                       window_end=q1.epoch(spec["eval_dates"][-1] + " 00:00:00") + 86400,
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
              "applications_in_log": ["application_1_2"],
              "days": {d: {"sha256": h, "checks": list(qp.RUNNER_CHECKS),
                           "uploaded_as": f"{root}/raw/ais-{d}.csv.zst"} for d, h in hashes.items()}}
    return spec_path, events, yarn, runner, region


STATUS = ("Application Report : \n\tApplication-Id : application_1_2\n\tApplication-Type : SPARK\n"
          "\tStart-Time : 1000\n\tFinish-Time : 5000\n\tState : FINISHED\n\tFinal-State : SUCCEEDED\n"
          "\tAggregate Resource Allocation : 10 MB-seconds, 2 vcore-seconds\n")
PILOT_DAYS = ["2024-01-08", "2024-01-15", "2024-01-22", "2024-01-29", "2024-02-05"]


def month_evidence(tmp: Path, spec: dict, sources=None):
    """A saved YARN status and a one-day pilot run of 2024-02-05 for the tiny month run."""
    end = q1.epoch("2024-02-05 00:00:00") + 86400
    pilot = cg.detect([r for r in tiny_month_receipts() if r.t < end], CFG,
                      window_start=q1.epoch("2024-01-08 00:00:00"), window_end=end,
                      available_days=set(PILOT_DAYS), source_snapshot="p" * 64)
    run = tmp / "pilot"
    run.mkdir(exist_ok=True)
    (run / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in pilot))
    (run / "summary.json").write_text(json.dumps({
        "scope": {"eval_date": "2024-02-05"},
        "input": {"source_sha256": sources or {d: spec["source_sha256"][d] for d in PILOT_DAYS}},
        "detector_version": cg.DETECTOR_VERSION, "config_hash": spec["config_hash"]}))
    status = tmp / "status.txt"
    status.write_text(STATUS)
    return run, status


MISSING = object()


class TestReport(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.spec_path, self.events, self.yarn, self.runner, self.region = tiny_month_run(self.tmp)
        self.pilot_run, self.status = month_evidence(self.tmp, json.loads(self.spec_path.read_text()))

    def report(self, events=None, yarn=None, runner=None, pilot_run=MISSING, application_status=MISSING,
               mode="yarn_month"):
        (self.tmp / "e.jsonl").write_text("".join(json.dumps(e) + "\n" for e in (events or self.events)))
        (self.tmp / "y.json").write_text(json.dumps(yarn or self.yarn))
        (self.tmp / "r.json").write_text(json.dumps(runner or self.runner))
        return qm.report(self.spec_path, self.tmp / "e.jsonl", self.tmp / "y.json", self.tmp / "r.json",
                         pilot_run=self.pilot_run if pilot_run is MISSING else pilot_run,
                         application_status=self.status if application_status is MISSING else application_status,
                         mode=mode)

    def test_consistent_month_run_passes_and_counts_the_gap(self):
        rep = self.report()
        self.assertTrue(rep["ok"], rep["checks"])
        self.assertEqual((rep["status"], rep["mode"], rep["missing_evidence"]), ("passed", "yarn_month", []))
        self.assertTrue(rep["checks"]["yarn_reports_succeeded"])
        self.assertTrue(rep["checks"]["pilot_day_reproduced"])
        study = rep["in_study"]
        self.assertEqual(sum(study["final_by_coverage"].values()), 1)
        self.assertEqual(sum(study["per_day"]["2024-02-05"].values()), 1)
        self.assertEqual(len(study["per_day"]), 29)
        self.assertNotIn("367000001", json.dumps(rep))

    def test_pilot_must_be_the_months_preselected_day(self):
        rep = self.report()
        self.assertTrue(rep["checks"]["pilot_is_preselected"])
        self.assertEqual(rep["pilot_day_check"]["preselected_day"], "2024-02-05")
        sel = json.loads((ROOT / "docs/gs14_pilot_days_2024.json").read_text())
        sel["pilots"]["2024-02"]["day"] = "2024-02-06"
        other = self.tmp / "other_pilot_days.json"
        other.write_text(json.dumps(sel))
        missing = self.tmp / "no_such_pilot_days.json"
        wrong = json.loads((ROOT / "docs/gs14_pilot_days_2024.json").read_text())
        wrong["kind"] = "something_else"  # right February day, wrong record
        wrong_kind = self.tmp / "wrong_kind.json"
        wrong_kind.write_text(json.dumps(wrong))
        for name, path in (("another day preselected", other), ("no selection record", missing),
                           ("not a pilot-day record", wrong_kind)):
            with self.subTest(case=name):
                (self.tmp / "e.jsonl").write_text("".join(json.dumps(e) + "\n" for e in self.events))
                (self.tmp / "y.json").write_text(json.dumps(self.yarn))
                (self.tmp / "r.json").write_text(json.dumps(self.runner))
                rep = qm.report(self.spec_path, self.tmp / "e.jsonl", self.tmp / "y.json", self.tmp / "r.json",
                                pilot_run=self.pilot_run, application_status=self.status, pilot_days=path)
                self.assertFalse(rep["checks"]["pilot_is_preselected"])
                self.assertEqual(rep["ok"], False)
                if name == "no selection record":  # evidence not available
                    self.assertEqual((rep["status"], rep["missing_evidence"]), ("incomplete", ["pilot_days"]))
                    self.assertEqual(rep["pilot_day_check"]["preselected_problem"], "missing")
                elif name == "another day preselected":  # a readable selection that names another day
                    self.assertEqual((rep["status"], rep["missing_evidence"]), ("failed", []))
                    self.assertEqual((rep["pilot_day_check"]["preselected_day"],
                                      rep["pilot_day_check"]["preselected_problem"]), ("2024-02-06", None))
                else:
                    self.assertEqual((rep["status"], rep["missing_evidence"]), ("failed", []))
                    self.assertEqual(rep["pilot_day_check"]["preselected_problem"], "not a gs14_pilot_days record")

    def test_the_report_names_why_the_preselected_day_is_unavailable(self):
        good = ROOT / "docs/gs14_pilot_days_2024.json"
        self.assertEqual(qm.preselected_pilot("2024-02", good), ("2024-02-05", None))
        sel = json.loads(good.read_text())
        no_march = json.loads(good.read_text())
        del no_march["pilots"]["2024-03"]
        cases = {
            "missing": (None, "missing"),
            "not json": ("{not json", "unreadable: JSONDecodeError"),
            "a list": ([], "not a gs14_pilot_days record"),
            "wrong kind": (dict(sel, kind="other"), "not a gs14_pilot_days record"),
            "month not listed": (no_march, "no pilot day listed for 2024-03"),
            "day not a string": (dict(sel, pilots={**sel["pilots"], "2024-03": {"day": 17}}),
                                 "no pilot day listed for 2024-03"),
        }
        for name, (content, problem) in cases.items():
            with self.subTest(case=name):
                path = self.tmp / f"sel_{name.replace(' ', '_')}.json"
                if content is not None:
                    path.write_text(content if isinstance(content, str) else json.dumps(content))
                self.assertEqual(qm.preselected_pilot("2024-03", path), (None, problem))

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
            "ran_on_yarn": lambda y, r, e: y.update(master="local[2]"),
            "every_event_accounted_once": lambda y, r, e: e.append(dict(e[0], status="provisional")),
        }
        for check, change in cases.items():
            with self.subTest(check=check):
                y, r, e = copy.deepcopy(self.yarn), copy.deepcopy(self.runner), copy.deepcopy(self.events)
                change(y, r, e)
                rep = self.report(events=e, yarn=y, runner=r)
                self.assertFalse(rep["ok"])
                self.assertFalse(rep["checks"][check])

    def test_only_a_yarn_application_seen_in_the_runner_log_counts_as_a_yarn_run(self):
        cases = {
            "local master": lambda y, r: y.update(master="local[2]"),
            "malformed id": lambda y, r: y.update(application_id="local-1796932269966"),
            "id not in runner log": lambda y, r: r.update(applications_in_log=["application_1_3"]),
            "two applications in log": lambda y, r: r.update(applications_in_log=["application_1_2", "application_1_3"]),
            "no runner log": lambda y, r: r.pop("applications_in_log"),
        }
        self.assertTrue(self.report()["checks"]["ran_on_yarn"])
        for name, change in cases.items():
            with self.subTest(name):
                y, r = copy.deepcopy(self.yarn), copy.deepcopy(self.runner)
                change(y, r)
                rep = self.report(yarn=y, runner=r)
                self.assertFalse(rep["checks"]["ran_on_yarn"])
                self.assertFalse(rep["ok"])

    def test_every_event_is_in_exactly_one_bucket(self):
        acc = self.report()["event_accounting"]
        self.assertEqual(acc["accounted"], acc["total"])
        self.assertEqual(acc["total"], len(self.events))
        self.assertEqual(acc["buckets"].get("counted"), 1)
        moved = copy.deepcopy(self.events)
        for e in moved:
            e["event_date"] = "2024-01-10"
        got = qm.event_accounting(moved, self.region, json.loads(self.spec_path.read_text())["eval_dates"])
        self.assertNotIn("counted", got["buckets"])
        self.assertEqual(sum(got["buckets"].values()), len(moved))

    def test_saved_yarn_status_must_name_this_application_and_success(self):
        path = self.tmp / "other-status.txt"
        for text, want in ((STATUS, True), (STATUS.replace("SUCCEEDED", "FAILED"), False),
                           (STATUS.replace("application_1_2", "application_1_9"), False)):
            with self.subTest(want=want, text=text[40:80]):
                path.write_text(text)
                rep = self.report(application_status=path)
                self.assertIs(rep["checks"]["yarn_reports_succeeded"], want)
                self.assertIs(rep["ok"], want)
                self.assertEqual(rep["status"], "passed" if want else "failed")
        self.assertEqual(rep["yarn_application_report"]["wall_seconds"], 4.0)

    def test_missing_acceptance_evidence_is_incomplete_never_ok(self):
        cases = {"no application status": ({"application_status": None}, ["application_status"]),
                 "no pilot run": ({"pilot_run": None}, ["pilot_run"]),
                 "neither": ({"application_status": None, "pilot_run": None}, ["application_status", "pilot_run"])}
        for name, (kwargs, missing) in cases.items():
            with self.subTest(name):
                rep = self.report(**kwargs)
                self.assertEqual(rep["status"], "incomplete")
                self.assertFalse(rep["ok"])
                self.assertEqual(rep["missing_evidence"], missing)
                self.assertTrue(all(rep["checks"].values()))  # every check that ran passed, still not ok

    def test_cli_without_evidence_exits_incomplete_and_writes_nothing(self):
        self.report()  # writes the run files
        doc = self.tmp / "doc.json"
        base = ["report", "--spec", str(self.spec_path), "--events", str(self.tmp / "e.jsonl"),
                "--summary", str(self.tmp / "y.json"), "--runner", str(self.tmp / "r.json"), "--write-doc"]
        with mock.patch.object(qm, "DOC", doc), mock.patch("sys.stdout", io.StringIO()), \
                mock.patch("sys.stderr", io.StringIO()):
            for extra in ([], ["--pilot-run", str(self.pilot_run)], ["--application-status", str(self.status)]):
                with self.subTest(extra=extra[:1]):
                    self.assertEqual(qm.main(base + extra), 3)
                    self.assertFalse(doc.exists())

    def test_local_synthetic_mode_is_labelled_and_never_ok(self):
        local = copy.deepcopy(self.yarn)
        local.update(master="local[2]", application_id="local-1")
        rep = self.report(yarn=local, pilot_run=None, application_status=None, mode="local_synthetic")
        self.assertEqual((rep["status"], rep["mode"], rep["missing_evidence"]),
                         ("passed_local_synthetic", "local_synthetic", []))
        self.assertFalse(rep["ok"])
        self.assertFalse(self.report(yarn=local)["ok"])  # the same run in the default mode fails
        with self.assertRaises(ValueError):
            self.report(mode="yarn")

    def test_receipt_lists_each_day_and_what_is_runner_reported(self):
        rec = self.report()["receipt"]
        spec = json.loads(self.spec_path.read_text())
        self.assertEqual(sorted(rec["per_day"]), sorted(spec["source_sha256"]))
        self.assertEqual(rec["spec_sha256"], hashlib.sha256(self.spec_path.read_bytes()).hexdigest())
        self.assertIn("application_id", rec["runner_reported"])

    def test_month_summary_agrees_with_the_pilot_summary_day_by_day(self):
        for day in ("2024-02-05", "2024-02-06"):
            s = q1.summarize(self.events, self.region, day)
            rows = qm.counted(self.events, self.region, day)
            self.assertEqual(len(rows), sum(s["final_by_coverage"].values()))



def crossing_traffic():
    """One gap inside Feb 5, one silence the pilot right-censors, one that starts too late for it."""
    base = q1.epoch("2024-02-05 00:00:00")
    out = []
    for t in list(range(base + 36000, base + 39600, 60)) + list(range(base + 45000, base + 48000, 60)):
        out.append(Receipt("367000001", t, 40.5, -73.8))       # 10:00-11:00, 12:30-13:20
    for t in list(range(base + 72000, base + 79200, 60)) + list(range(base + 97200, base + 100800, 60)):
        out.append(Receipt("367000002", t, 40.51, -73.81))     # until 22:00, back Feb 6 03:00
    for t in list(range(base + 79200, base + 84540, 60)) + list(range(base + 90000, base + 93600, 60)):
        out.append(Receipt("367000003", t, 40.49, -73.79))     # until 23:28, back Feb 6 01:00
    return out


def month_and_pilot(receipts, template):
    month = cg.detect(receipts, CFG, window_start=q1.epoch("2024-01-04 00:00:00"),
                      window_end=q1.epoch("2024-02-29 00:00:00") + 86400,
                      available_days=set(template["available_days"]), source_snapshot="m" * 64)
    end = q1.epoch("2024-02-05 00:00:00") + 86400
    pilot = cg.detect([r for r in receipts if r.t < end], CFG, window_start=q1.epoch("2024-01-08 00:00:00"),
                      window_end=end, available_days=set(PILOT_DAYS), source_snapshot="p" * 64)
    return month, pilot, end


class TestPilotDayCheck(unittest.TestCase):
    def setUp(self):
        self.template = qm.make_template("2024-02", CFG)
        reg = self.template["region"]
        self.region = q1.Region(**{k: reg[k] for k in ("name", "south", "west", "north", "east", "margin_km")})
        self.month, self.pilot, self.end = month_and_pilot(crossing_traffic(), self.template)
        self.min_gap = CFG["dark_gap_min_minutes"] * 60

    def check(self, month=None, pilot=None):
        return qm.pilot_day_check(month or self.month, pilot or self.pilot, self.region, "2024-02-05",
                                  pilot_window_end=self.end, min_gap_s=self.min_gap)

    def test_pilot_gaps_reproduced_and_day_end_gaps_explained(self):
        got = self.check()
        self.assertTrue(got["holds"], got)
        self.assertEqual((got["pilot_counted"], got["reproduced_identically"], got["month_counted"]), (1, 1, 3))
        self.assertEqual(got["extra_in_month"], {"pilot_had_no_event_too_close_to_its_end": 1,
                                                 "pilot_right_censored": 1})

    def test_a_changed_pilot_gap_fails(self):
        flip = {"supported": "unknown", "unknown": "supported", "coverage_drop": "unknown"}
        for field in ("coverage_status", "window_end", "evidence"):
            with self.subTest(field=field):
                month = copy.deepcopy(self.month)
                e = next(e for e in month if e["participants"] == ["367000001"] and e["status"] == "final")
                e[field] = {"coverage_status": flip[e["coverage_status"]], "window_end": "2024-02-05T12:31:00Z",
                            "evidence": {**e["evidence"], "baseline_windows": 99}}[field]
                self.assertFalse(self.check(month=month)["holds"])

    def test_a_missing_pilot_gap_fails(self):
        month = [e for e in self.month if e["participants"] != ["367000001"]]
        got = self.check(month=month)
        self.assertFalse(got["holds"])
        self.assertEqual(got["reproduced_identically"], 0)

    def test_an_extra_gap_inside_the_pilot_day_is_unexplained(self):
        pilot = [e for e in self.pilot if e["participants"] != ["367000001"]]
        got = self.check(pilot=pilot)
        self.assertFalse(got["holds"])
        self.assertEqual(got["extra_in_month"]["unexplained"], 1)

    def test_report_runs_the_check_and_needs_the_same_source_bytes(self):
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp)
        spec_path, events, yarn, runner, region = tiny_month_run(tmp)
        spec = json.loads(spec_path.read_text())
        (tmp / "e.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))
        (tmp / "y.json").write_text(json.dumps(yarn))
        (tmp / "r.json").write_text(json.dumps(runner))
        good = {d: spec["source_sha256"][d] for d in PILOT_DAYS}
        for sources, want in ((good, True), ({**good, "2024-02-05": "0" * 64}, False)):
            with self.subTest(same_bytes=want):
                run, status = month_evidence(tmp, spec, sources)
                rep = qm.report(spec_path, tmp / "e.jsonl", tmp / "y.json", tmp / "r.json", pilot_run=run,
                                application_status=status)
                self.assertIs(rep["checks"]["pilot_day_reproduced"], want)
                self.assertIs(rep["ok"], want)
                self.assertEqual(rep["pilot_day_check"]["reproduced_identically"], 1)


if __name__ == "__main__":
    unittest.main()
