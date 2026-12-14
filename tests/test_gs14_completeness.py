"""GS-14 completion check on synthetic month runs and the real February record (no data read)."""
from __future__ import annotations

import copy
import datetime as dt
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.detectors import coverage_gaps as cg  # noqa: E402
from ghost_ships.detectors import gs14_completeness as gc  # noqa: E402
from ghost_ships.detectors.q1_pilot import load_thresholds  # noqa: E402

CFG = load_thresholds(ROOT / "configs/config.yaml")
CONFIG_HASH = cg.config_hash(cg._params(CFG))
BASELINE = CFG["coverage_baseline_days"]


PILOT_DAYS = json.loads((ROOT / "docs/gs14_pilot_days_2024.json").read_text())
PILOTS = gc.pilot_days_map(PILOT_DAYS)


def check(runs, cfg=CFG, pilot_days=PILOT_DAYS, **kw):
    return gc.check_year(runs, cfg=cfg, pilot_days=pilot_days, **kw)

REGION = {"east": -73.3, "margin_km": 10.0, "name": "ny_bight", "north": 40.9, "south": 40.2, "west": -74.3}
MONTHS = [f"2024-{m:02d}" for m in range(1, 13)]


def fake_sha(day: str, salt: str = "") -> str:
    return hashlib.sha256(f"{day}{salt}".encode()).hexdigest()


def month_run(month: str, *, config_hash=CONFIG_HASH, region=REGION, salt="", baseline_days=BASELINE):
    """A spec exactly as scripts/q1_month.py builds one, and a passed yarn_month record bound to it."""
    evals = gc.month_days(month)
    first = dt.date.fromisoformat(evals[0])
    baseline = [(first - dt.timedelta(days=k)).isoformat() for k in range(baseline_days, 0, -1)]
    hashes = {d: fake_sha(d, salt) for d in baseline + evals}
    spec = {"kind": "q1_month_spec", "month": month, "eval_dates": evals, "baseline_dates": baseline,
            "available_days": baseline + evals, "source_sha256": hashes,
            "source_snapshot": gc.snapshot_id(hashes), "config_hash": config_hash,
            "detector_version": "gs06-oracle-0.2", "region": dict(region)}
    record = {"status": "passed", "ok": True, "mode": "yarn_month", "month": month,
              "checks": {"ran_on_yarn": True, "same_spec": True, "every_event_accounted_once": True},
              "source_snapshot": spec["source_snapshot"], "config_hash": config_hash,
              "detector_version": "gs06-oracle-0.2", "region": dict(region),
              "event_accounting": {"buckets": {"censored_on_eval_days": 7, "censored_on_baseline_days": 3}},
              "pilot_day_check": {"day": PILOTS.get(month), "holds": True}}
    return seal(f"{month}.json", record, spec)


def seal(name, record, spec):
    spec_bytes = spec_file(spec)
    record = {**record, "receipt": {"spec_sha256": hashlib.sha256(spec_bytes).hexdigest()}}
    return (name, record, spec, spec_bytes)


def spec_file(spec) -> bytes:
    return json.dumps(spec, indent=1, sort_keys=True).encode()


def as_input(runs):
    """check_year takes (name, record, spec bytes); the parsed spec is kept above only for editing."""
    return [(name, record, spec_bytes) for name, record, _, spec_bytes in runs]


def year_runs(**kw):
    return [month_run(m, **kw) for m in MONTHS]


class TestYear(unittest.TestCase):
    def test_full_year_is_complete_and_records_boundaries(self):
        v = check(as_input(year_runs()))
        self.assertEqual(v["status"], "complete", v["problems"] or v["runs_rejected"])
        self.assertEqual((v["days_expected"], v["days_evaluated_once"], v["days_missing"]), (366, 366, 0))
        out_of_year = v["boundary"]["out_of_year_baseline_days"]
        self.assertEqual(sorted(out_of_year), [f"2023-12-{d:02d}" for d in range(4, 32)])
        self.assertEqual(v["boundary"]["year_end"]["window_end_day"], "2024-12-31")
        self.assertEqual(v["boundary"]["year_end"]["censored_on_eval_days"], 7)

    def test_a_missing_month_blocks_the_claim(self):
        runs = [r for r in year_runs() if r[0] != "2024-06.json"]
        v = check(as_input(runs))
        self.assertEqual(v["status"], "incomplete")
        self.assertEqual(v["missing_days"], gc.month_days("2024-06"))
        self.assertIn("30 of 366", v["blocking"])

    def test_a_missing_day_inside_a_run_is_caught(self):
        name, record, spec, _ = month_run("2024-02")
        spec = copy.deepcopy(spec)
        spec["eval_dates"].remove("2024-02-29")  # leap day silently left out
        runs = [r for r in year_runs() if r[0] != "2024-02.json"] + [seal(name, record, spec)]
        v = check(as_input(runs))
        self.assertEqual(v["status"], "incomplete")
        self.assertIn("2024-02.json", v["runs_rejected"])
        self.assertIn("2024-02-29", v["missing_days"])

    def test_a_day_evaluated_twice_is_not_complete(self):
        runs = year_runs() + [("2024-02-again.json",) + month_run("2024-02")[1:]]
        v = check(as_input(runs))
        self.assertEqual(v["status"], "incomplete")
        self.assertEqual(len(v["duplicated_days"]), 29)

    def test_runs_outside_the_year_are_flagged(self):
        v = check(as_input(year_runs() + [month_run("2025-01")]))
        self.assertEqual(v["status"], "incomplete")
        self.assertTrue(any("outside 2024" in p for p in v["problems"]))


class TestRunAcceptance(unittest.TestCase):
    def rejected_for(self, change_record=None, change_spec=None, reseal=True, expect=None):
        name, record, spec, _ = month_run("2024-03")
        record, spec = copy.deepcopy(record), copy.deepcopy(spec)
        if change_spec:
            change_spec(spec)
            record["source_snapshot"] = spec["source_snapshot"]  # a consistent runner would copy it
        if change_record:
            change_record(record)
        # reseal=True: the record is bound to the edited spec, so only the edit itself can reject it
        run = seal(name, record, spec) if reseal else (name, record, spec, spec_file(spec))
        runs = [r for r in year_runs() if r[0] != name] + [run]
        v = check(as_input(runs))
        self.assertEqual(v["status"], "incomplete")
        self.assertIn(name, v["runs_rejected"])
        self.assertEqual(v["missing_days"], gc.month_days("2024-03"))
        reasons = v["runs_rejected"][name]
        if expect:
            self.assertTrue(any(expect in r for r in reasons), reasons)
        return reasons

    def test_record_must_have_passed(self):
        self.rejected_for(change_record=lambda r: r.update(status="incomplete"))
        self.rejected_for(change_record=lambda r: r.update(ok=False))
        self.rejected_for(change_record=lambda r: r.update(mode="local_synthetic"))

    def test_every_check_must_be_true(self):
        self.rejected_for(change_record=lambda r: r["checks"].update(ran_on_yarn=False))
        self.rejected_for(change_record=lambda r: r.update(checks={}))

    def test_record_is_bound_to_the_exact_spec_bytes(self):
        reasons = self.rejected_for(change_spec=lambda s: s.update(note="edited after the run"), reseal=False)
        self.assertTrue(any("spec_sha256" in r for r in reasons))

    def test_spec_snapshot_must_match_its_hashes(self):
        self.rejected_for(change_spec=lambda s: s.update(source_snapshot="0" * 64),
                          expect="source_snapshot does not match")

    def test_record_and_spec_must_agree(self):
        for key, value in (("source_snapshot", "1" * 64), ("config_hash", "ffffffffffffffff"),
                           ("detector_version", "other"), ("region", {**REGION, "margin_km": 5.0}),
                           ("month", "2024-04")):
            self.rejected_for(change_record=lambda r, k=key, v=value: r.update({k: v}))

    def test_baseline_must_be_the_28_days_before_the_month(self):
        def shorter(s):
            day = s["baseline_dates"].pop(0)
            del s["source_sha256"][day]
            s["source_snapshot"] = gc.snapshot_id(s["source_sha256"])
        self.rejected_for(change_spec=shorter, expect="baseline is not")
        # right files hashed, but the spec says the run used a different baseline
        self.rejected_for(change_spec=lambda s: s.update(baseline_dates=s["baseline_dates"][::-1]),
                          expect="baseline is not")

    def test_source_hashes_must_be_lowercase_sha256_for_exactly_the_used_days(self):
        def upper(s):
            d = s["eval_dates"][0]
            s["source_sha256"][d] = s["source_sha256"][d].upper()
            s["source_snapshot"] = gc.snapshot_id(s["source_sha256"])
        self.rejected_for(change_spec=upper, expect="lowercase SHA-256")

        def extra(s):
            s["source_sha256"]["2024-05-01"] = fake_sha("2024-05-01")
            s["source_snapshot"] = gc.snapshot_id(s["source_sha256"])
        self.rejected_for(change_spec=extra, expect="not exactly baseline")


class TestConsistency(unittest.TestCase):
    def test_one_detector_and_region_across_runs(self):
        for kw in ({"region": {**REGION, "name": "other"}},):
            runs = [r for r in year_runs() if r[0] != "2024-07.json"] + [month_run("2024-07", **kw)]
            v = check(as_input(runs))
            self.assertEqual(v["status"], "incomplete", kw)
            self.assertTrue(v["problems"], kw)

    def test_a_source_day_has_one_hash_across_runs(self):
        # August's run claims a different file for July days that July's run evaluated
        runs = [r for r in year_runs() if r[0] != "2024-08.json"] + [month_run("2024-08", salt="x")]
        v = check(as_input(runs))
        self.assertEqual(v["status"], "incomplete")
        self.assertTrue(any("conflicting SHA-256" in p for p in v["problems"]))

    def test_source_manifest_hashes_are_enforced(self):
        manifest = {d: fake_sha(d) for d in gc.year_days()}
        self.assertEqual(check(as_input(year_runs()), source_manifest=manifest)["status"], "complete")
        manifest["2024-05-05"] = "0" * 64
        v = check(as_input(year_runs()), source_manifest=manifest)
        self.assertEqual(v["status"], "incomplete")
        self.assertIn("2024-05-05", " ".join(v["problems"]))


class TestConfig(unittest.TestCase):
    def test_baseline_length_and_hash_come_from_the_config(self):
        self.assertEqual(CONFIG_HASH, json.loads((ROOT / "docs/q1_month_run.json").read_text())["config_hash"])
        v = check(as_input(year_runs()))
        self.assertEqual((v["baseline_days"], v["config_hash"]), (BASELINE, CONFIG_HASH))

    def test_runs_under_another_config_are_rejected(self):
        runs = [r for r in year_runs() if r[0] != "2024-07.json"] + [month_run("2024-07", config_hash="f" * 16)]
        v = check(as_input(runs))
        self.assertEqual(v["status"], "incomplete")
        self.assertTrue(any("different GS-06 config" in r for r in v["runs_rejected"]["2024-07.json"]))

    def test_a_different_configured_baseline_is_followed(self):
        cfg = dict(CFG, coverage_baseline_days=BASELINE - 7)
        chash = cg.config_hash(cg._params(cfg))
        runs = [month_run(m, config_hash=chash, baseline_days=BASELINE - 7) for m in MONTHS]
        self.assertEqual(check(as_input(runs), cfg=cfg)["status"], "complete")
        v = check(as_input(year_runs()), cfg=cfg)  # 28-day specs, run under the 28-day config
        self.assertEqual(len(v["runs_rejected"]), 12)
        self.assertTrue(any(f"{BASELINE - 7} days" in r for r in v["runs_rejected"]["2024-01.json"]))

    def test_missing_or_bad_baseline_setting_fails_closed(self):
        with self.assertRaises(KeyError):
            check(as_input(year_runs()), cfg={k: v for k, v in CFG.items() if k != "coverage_baseline_days"})
        with self.assertRaises(ValueError):
            check(as_input(year_runs()), cfg=dict(CFG, coverage_baseline_days=0))


class TestRealRecordAndCli(unittest.TestCase):
    def test_real_february_record_is_accepted_and_the_year_is_incomplete(self):
        spec_bytes = (ROOT / "docs/q1_month_spec_2024-02.json").read_bytes()
        run = ("q1_month_run.json", json.loads((ROOT / "docs/q1_month_run.json").read_text()), spec_bytes)
        v = check([run])
        self.assertEqual(v["runs_rejected"], {})
        self.assertEqual((v["status"], v["days_evaluated_once"], v["days_missing"]), ("incomplete", 29, 337))
        self.assertNotIn("2024-02-29", v["missing_days"])

    def test_cli_exit_codes(self):
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            args = []
            for name, record, spec, spec_bytes in year_runs():
                (d / f"r-{name}").write_text(json.dumps(record))
                (d / f"s-{name}").write_bytes(spec_bytes)
                args += ["--run", str(d / f"r-{name}"), str(d / f"s-{name}")]
            cli = [sys.executable, str(ROOT / "scripts/gs14_completeness.py")]
            r = subprocess.run(cli + args + ["--out", str(d / "v.json")], capture_output=True, text=True)
            self.assertEqual(r.returncode, 0, r.stderr)
            self.assertEqual(json.loads((d / "v.json").read_text())["status"], "complete")
            r = subprocess.run(cli + args[:-3] + ["--out", str(d / "v.json")], capture_output=True, text=True)
            self.assertEqual(r.returncode, 3)
            r = subprocess.run(cli + ["--run", str(d / "nope"), str(d / "nope"), "--out", str(d / "v.json")],
                               capture_output=True, text=True)
            self.assertEqual(r.returncode, 2)




class TestPreselectedPilots(unittest.TestCase):
    """PO rule on #15: a month counts only if its pilot is its preselected day."""

    def test_a_month_whose_pilot_is_not_the_preselected_day_is_rejected(self):
        runs = year_runs()
        name, record, spec, spec_bytes = runs[6]  # July
        other = "2024-07-01" if PILOTS["2024-07"] != "2024-07-01" else "2024-07-02"
        runs[6] = (name, {**record, "pilot_day_check": {"day": other, "holds": True}}, spec, spec_bytes)
        v = check(as_input(runs))
        self.assertEqual(v["status"], "incomplete")
        self.assertIn(name, v["runs_rejected"])
        self.assertTrue(any("preselected" in r for r in v["runs_rejected"][name]))

    def test_a_month_record_without_a_pilot_check_is_rejected(self):
        runs = year_runs()
        name, record, spec, spec_bytes = runs[2]
        runs[2] = (name, {k: v for k, v in record.items() if k != "pilot_day_check"}, spec, spec_bytes)
        v = check(as_input(runs))
        self.assertIn(name, v["runs_rejected"])

    def test_the_verdict_records_the_pilot_days_it_checked_against(self):
        v = check(as_input(year_runs()))
        self.assertEqual(v["status"], "complete")
        self.assertEqual((v["pilot_days"]["days"], v["pilot_days"]["seed"]), (PILOTS, PILOT_DAYS["seed"]))

    def test_unusable_pilot_selections_are_refused(self):
        bad = {
            "wrong kind": dict(PILOT_DAYS, kind="other"),
            "wrong year": dict(PILOT_DAYS, year=2023),
            "month missing": dict(PILOT_DAYS, pilots={k: v for k, v in PILOT_DAYS["pilots"].items() if k != "2024-05"}),
            "day outside its month": dict(PILOT_DAYS, pilots={**PILOT_DAYS["pilots"], "2024-05": {"day": "2024-06-01"}}),
            "not a dict": [],
        }
        for name, sel in bad.items():
            with self.subTest(case=name), self.assertRaises(ValueError):
                check(as_input(year_runs()), pilot_days=sel)

    def test_committed_february_record_passes_the_pilot_rule(self):
        record = json.loads((ROOT / "docs/q1_month_run.json").read_text())
        self.assertEqual(record["pilot_day_check"]["day"], PILOTS["2024-02"])

if __name__ == "__main__":
    unittest.main()
