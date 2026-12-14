"""GS-06 U2 re-run at a lower dark-gap threshold (PO release on #11, 2026-12-14).

The release allows one February re-run at dark_gap_min_minutes 30 on the reviewed February inputs:
reuse the HDFS raw byte by byte (no re-staging, no download), write a new record (never
docs/q1_month_run.json), and keep it refused as a GS-14 month. These tests cover the three tools
that make that possible: ``q1_month.py respec``, the runner's ``--reuse-raw`` and
``q1_month.py report --record-out``.
"""
from __future__ import annotations

import copy
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile
import textwrap
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "tests"))

from ghost_ships.detectors import coverage_gaps as cg  # noqa: E402
from ghost_ships.detectors import gs14_completeness as gc  # noqa: E402
import q1_month as qm  # noqa: E402
import q1_yarn_parity as qp  # noqa: E402
from test_q1_month import CFG, month_evidence, tiny_month_run  # noqa: E402

REVIEWED = ROOT / "docs/q1_month_spec_2024-02.json"
SHARED_HASH = cg.config_hash(cg._params(CFG))
THIRTY_HASH = cg.config_hash(dict(cg._params(CFG), dark_gap_min_minutes=30))


class TestRespec(unittest.TestCase):
    def test_only_the_threshold_changes_and_the_reviewed_spec_is_named(self):
        raw = REVIEWED.read_bytes()
        old = json.loads(raw)
        new = qm.respec(raw, dark_gap_min_minutes=30, spec_file="docs/q1_month_spec_2024-02.json")
        self.assertEqual(new["config_hash"], THIRTY_HASH)
        self.assertEqual(new["config"], dict(old["config"], dark_gap_min_minutes=30))
        for key in ("files", "source_sha256", "source_snapshot", "eval_dates", "baseline_dates",
                    "available_days", "region", "detector_version", "month", "kind"):
            self.assertEqual(new[key], old[key], key)
        prov = new["provenance"]
        self.assertEqual(prov["derived_from"], {
            "spec_file": "docs/q1_month_spec_2024-02.json", "spec_sha256": hashlib.sha256(raw).hexdigest(),
            "config_hash": old["config_hash"], "dark_gap_min_minutes": 60})
        self.assertEqual((prov["downloaded"], prov["reused_local"]), ([], []))
        self.assertEqual(prov["known_days_matched"], sorted(old["source_sha256"]))
        self.assertEqual(old, json.loads(raw))  # input untouched

    def test_bad_requests_are_refused(self):
        raw = REVIEWED.read_bytes()
        tampered = json.loads(raw)
        tampered["config"]["coverage_radius_km"] = 11  # config no longer matches its hash
        moved = json.loads(raw)
        moved["source_snapshot"] = "0" * 64
        cases = {"unchanged threshold": (raw, 60, "not below"), "higher threshold": (raw, 120, "not below"),
                 "zero": (raw, 0, "positive integer"), "negative": (raw, -30, "positive integer"),
                 "not an int": (raw, 30.0, "positive integer"), "bool": (raw, True, "positive integer"),
                 "tampered config": (json.dumps(tampered).encode(), 30, "config_hash"),
                 "wrong snapshot": (json.dumps(moved).encode(), 30, "source_snapshot"),
                 "not a month spec": (json.dumps(dict(json.loads(raw), kind="q1_month_template")).encode(), 30,
                                      "not a q1_month_spec")}
        for name, (data, minutes, why) in cases.items():
            with self.subTest(name):
                with self.assertRaisesRegex(ValueError, why):
                    qm.respec(data, dark_gap_min_minutes=minutes, spec_file="docs/q1_month_spec_2024-02.json")

    def test_only_the_committed_reviewed_spec_is_a_source(self):
        """#113 review: refused before anything is written or spent, not only at --record-out."""
        raw = REVIEWED.read_bytes()
        reformatted = (json.dumps(json.loads(raw), indent=1) + "\n").encode()  # same content, other bytes
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp)
        record = json.loads((ROOT / "docs/q1_month_run.json").read_text())

        def with_record(**change):
            path = tmp / f"record{len(list(tmp.iterdir()))}.json"
            path.write_text(json.dumps(dict(record, **change)))
            return path

        cases = {
            "another path, same bytes": (raw, "tmp/copy_of_spec.json", None, "committed reviewed spec"),
            "right name, other bytes": (reformatted, "docs/q1_month_spec_2024-02.json", None, "byte-identical"),
            "record names another spec": (raw, "docs/q1_month_spec_2024-02.json",
                                          with_record(receipt=dict(record["receipt"], spec_sha256="0" * 64)),
                                          "passed month record"),
            "record is another month": (raw, "docs/q1_month_spec_2024-02.json", with_record(month="2024-03"),
                                        "passed month record"),
            "record did not pass": (raw, "docs/q1_month_spec_2024-02.json", with_record(status="incomplete"),
                                    "passed month record"),
            "record unreadable": (raw, "docs/q1_month_spec_2024-02.json", tmp / "missing.json", "cannot read"),
        }
        for name, (data, spec_file, doc, why) in cases.items():
            with self.subTest(name):
                with mock.patch.object(qm, "DOC", doc or qm.DOC):
                    with self.assertRaisesRegex(ValueError, why):
                        qm.respec(data, dark_gap_min_minutes=30, spec_file=spec_file)

    def test_cli_refuses_a_copy_and_writes_nothing(self):
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp)
        copy = tmp / "q1_month_spec_2024-02.json"
        copy.write_bytes(REVIEWED.read_bytes())
        out = tmp / "spec30.json"
        with mock.patch("sys.stdout", io.StringIO()), mock.patch("sys.stderr", io.StringIO()) as err:
            code = qm.main(["respec", "--spec", str(copy), "--dark-gap-min-minutes", "30", "--out", str(out)])
        self.assertEqual(code, 2)
        self.assertIn("committed reviewed spec", err.getvalue())
        self.assertFalse(out.exists())

    def test_cli_writes_once(self):
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp)
        out = tmp / "spec30.json"
        argv = ["respec", "--spec", str(REVIEWED), "--dark-gap-min-minutes", "30", "--out", str(out)]
        with mock.patch("sys.stdout", io.StringIO()), mock.patch("sys.stderr", io.StringIO()):
            self.assertEqual(qm.main(argv), 0)
            first = out.read_bytes()
            self.assertEqual(qm.main(argv), 2)
        self.assertEqual(out.read_bytes(), first)
        self.assertEqual(json.loads(first)["config_hash"], THIRTY_HASH)


def reuse_runner(runner: dict, raw: str) -> dict:
    """The runner record a --reuse-raw run writes, for the tiny month's days."""
    out = copy.deepcopy(runner)
    out["raw_reused_from"] = raw
    out["days"] = {d: {"sha256": v["sha256"], "checks": list(qp.REUSE_CHECKS), "read_from": f"{raw}/ais-{d}.csv.zst"}
                   for d, v in runner["days"].items()}
    return out


class TestReusedRawRunner(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        _, _, self.yarn, self.runner, _ = tiny_month_run(self.tmp)
        self.hashes = {d: v["sha256"] for d, v in self.runner["days"].items()}
        self.raw = "hdfs://nn/user/me/ghost-ships/q1-spark/month-old/raw"
        self.yarn["input"]["paths"] = [f"{self.raw}/ais-{d}.csv.zst" for d in sorted(self.hashes)]
        self.runner["hdfs_root"] = "hdfs://nn/user/me/ghost-ships/q1-spark/month-new"
        self.good = reuse_runner(self.runner, self.raw)

    def test_a_reused_raw_run_is_consistent(self):
        self.assertTrue(qp._runner_consistent(self.good, self.yarn, self.hashes))

    def test_claims_that_do_not_match_a_reuse_are_refused(self):
        day = sorted(self.hashes)[0]
        def edit(fn):
            r = copy.deepcopy(self.good)
            fn(r)
            return r
        cases = {
            "claims the staging checks": edit(lambda r: r["days"][day].update(checks=list(qp.RUNNER_CHECKS))),
            "claims an upload": edit(lambda r: r["days"][day].update(uploaded_as=r["days"][day]["read_from"])),
            "reads another file": edit(lambda r: r["days"][day].update(read_from=f"{self.raw}/ais-2099-01-01.csv.zst")),
            "names another raw dir": edit(lambda r: r.update(raw_reused_from=self.raw + "-x")),
            "raw dir is not HDFS": edit(lambda r: r.update(raw_reused_from="/tmp/raw")),
            "raw dir inside the new root": reuse_runner(self.runner, self.runner["hdfs_root"] + "/raw"),
            "a day missing": edit(lambda r: r["days"].pop(day)),
            "wrong hash": edit(lambda r: r["days"][day].update(sha256="0" * 64)),
        }
        for name, runner in cases.items():
            with self.subTest(name):
                yarn = self.yarn
                if name == "raw dir inside the new root":
                    yarn = copy.deepcopy(self.yarn)
                    yarn["input"]["paths"] = [f"{self.runner['hdfs_root']}/raw/ais-{d}.csv.zst" for d in sorted(self.hashes)]
                self.assertFalse(qp._runner_consistent(runner, yarn, self.hashes))

    def test_a_staged_run_still_needs_the_staging_checks(self):
        staged = copy.deepcopy(self.runner)
        staged["hdfs_root"] = self.raw[: -len("/raw")]
        for d, v in staged["days"].items():
            v["uploaded_as"] = f"{self.raw}/ais-{d}.csv.zst"
        self.assertTrue(qp._runner_consistent(staged, self.yarn, self.hashes))
        staged["days"][sorted(self.hashes)[0]]["checks"] = list(qp.REUSE_CHECKS)
        self.assertFalse(qp._runner_consistent(staged, self.yarn, self.hashes))


class TestRecordOut(unittest.TestCase):
    """report --record-out: a new write-once record for a threshold re-run, never the reviewed doc."""

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        spec60, _, _, _, _ = tiny_month_run(self.tmp)
        self.spec60 = spec60
        self.docs = self.tmp / "docs"
        self.docs.mkdir()
        self.doc = self.docs / "q1_month_run.json"  # the reviewed month record respec binds to
        self.doc_text = json.dumps({"month": "2024-02", "status": "passed", "receipt": {
            "spec_sha256": hashlib.sha256(spec60.read_bytes()).hexdigest()}}) + "\n"
        self.doc.write_text(self.doc_text)
        self.reviewed_spec = self.docs / "q1_month_spec_2024-02.json"  # what respec named
        self.reviewed_spec.write_bytes(spec60.read_bytes())
        self.R30 = self.docs / "q1_month_run_2024-02_dark_gap_30.json"  # the only names allowed in docs/
        self.S30 = self.docs / "q1_month_spec_2024-02_dark_gap_30.json"
        with mock.patch.object(qm, "DOC", self.doc), mock.patch.object(qm, "ROOT", self.tmp):
            spec30 = qm.respec(spec60.read_bytes(), dark_gap_min_minutes=30,
                               spec_file="docs/q1_month_spec_2024-02.json")
        sub = self.tmp / "s30"
        sub.mkdir()
        # rebuild the tiny run's evidence on the 30-minute spec (same receipts and bytes)
        with mock.patch.object(sys.modules["test_q1_month"], "CFG", dict(CFG, dark_gap_min_minutes=30)):
            _, self.events, self.yarn, self.runner, _ = tiny_month_run(sub)
        self.spec_path = sub / "spec.json"
        self.spec_path.write_text(json.dumps(spec30))
        spec_sha = hashlib.sha256(self.spec_path.read_bytes()).hexdigest()
        self.yarn["spec_sha256"] = self.runner["spec_sha256"] = spec_sha
        self.yarn["config_hash"] = spec30["config_hash"]
        raw = "hdfs://nn/user/me/ghost-ships/q1-spark/month-a/raw"
        self.runner["hdfs_root"] = "hdfs://nn/user/me/ghost-ships/q1-spark/month-a30"
        self.runner = reuse_runner(self.runner, raw)
        self.status = month_evidence(self.tmp, spec30)[1]
        for name, obj in (("y.json", self.yarn), ("r.json", self.runner)):
            (sub / name).write_text(json.dumps(obj))
        (sub / "e.jsonl").write_text("".join(json.dumps(e) + "\n" for e in self.events))
        self.sub = sub

    def argv(self, record, spec_out, *extra):
        return ["report", "--spec", str(self.spec_path), "--events", str(self.sub / "e.jsonl"),
                "--summary", str(self.sub / "y.json"), "--runner", str(self.sub / "r.json"),
                "--application-status", str(self.status), "--record-out", str(record),
                "--spec-out", str(spec_out), *extra]

    def run_cli(self, argv):
        with mock.patch.object(qm, "DOC", self.doc), mock.patch.object(qm, "ROOT", self.tmp), \
                mock.patch("sys.stdout", io.StringIO()), mock.patch("sys.stderr", io.StringIO()) as err:
            return qm.main(argv), err.getvalue()

    def test_writes_a_new_labelled_record_and_the_exact_spec(self):
        rec, spec_out = self.R30, self.S30
        code, err = self.run_cli(self.argv(rec, spec_out))
        self.assertEqual(code, 3, err)  # no pilot run at 30 minutes: incomplete, by design
        record = json.loads(rec.read_text())
        self.assertEqual(spec_out.read_bytes(), self.spec_path.read_bytes())
        self.assertEqual((record["record_kind"], record["gs14_month"]), ("threshold_rerun", False))
        self.assertEqual((record["status"], record["missing_evidence"]), ("incomplete", ["pilot_run"]))
        self.assertTrue(all(record["checks"].values()), record["checks"])
        self.assertEqual(record["config_hash"], THIRTY_HASH)
        self.assertEqual(record["derived_from"]["config_hash"], SHARED_HASH)
        self.assertEqual(record["receipt"]["spec_file"], "docs/q1_month_spec_2024-02_dark_gap_30.json")
        self.assertEqual(self.doc.read_text(), self.doc_text)
        self.assertEqual(oct(stat.S_IMODE(rec.stat().st_mode)), oct(0o644))

    def test_never_the_reviewed_files_and_never_twice(self):
        rec, spec_out = self.R30, self.S30
        reviewed_spec = self.reviewed_spec
        reviewed_bytes = reviewed_spec.read_bytes()
        for name, (r, s, why) in {"record over the reviewed doc": (self.doc, spec_out, "reviewed month record"),
                                  "spec over the reviewed spec": (rec, reviewed_spec, "reviewed month record"),
                                  "same path twice": (rec, rec, "must differ")}.items():
            with self.subTest(name):
                code, err = self.run_cli(self.argv(r, s))
                self.assertEqual(code, 2)
                self.assertIn(why, err)
                self.assertFalse(spec_out.exists() and name != "spec over the reviewed spec")
        self.assertEqual(self.doc.read_text(), self.doc_text)
        self.assertEqual(reviewed_spec.read_bytes(), reviewed_bytes)
        for target in (self.doc, reviewed_spec):  # refused by name, even where the file is absent
            with self.subTest(absent=target.name):
                saved = target.read_bytes()
                target.unlink()
                try:
                    code, err = self.run_cli(self.argv(target, spec_out) if target == self.doc
                                             else self.argv(rec, target))
                    self.assertEqual(code, 2)
                    self.assertIn("reviewed month record or spec", err)
                    self.assertFalse(target.exists() or rec.exists() or spec_out.exists())
                finally:
                    target.write_bytes(saved)
        self.assertEqual(self.run_cli(self.argv(rec, spec_out))[0], 3)
        first = rec.read_bytes()
        elsewhere = self.tmp / "elsewhere"
        elsewhere.mkdir()
        self.assertEqual(self.run_cli(self.argv(rec, elsewhere / "s30b.json"))[0], 2)
        self.assertEqual(rec.read_bytes(), first)
        self.assertFalse((elsewhere / "s30b.json").exists())

    def test_the_named_spec_must_be_the_committed_reviewed_spec(self):
        """Review note 1 on #113: a self-made, self-consistent 'derived' spec is not a re-run of the reviewed month."""
        rep = {"month": "2024-02", "status": "incomplete", "checks": {"all": True}, "receipt": {}}
        good = json.loads(self.spec_path.read_text())

        def attempt(spec=None, reviewed_bytes=None):
            for p in (self.R30, self.S30, self.tmp / "cand.json"):
                p.unlink(missing_ok=True)
            cand = self.tmp / "cand.json"
            cand.write_text(json.dumps(spec if spec is not None else good))
            saved = self.reviewed_spec.read_bytes()
            if reviewed_bytes is not None:
                self.reviewed_spec.write_bytes(reviewed_bytes)
            try:
                with mock.patch.object(qm, "DOC", self.doc), mock.patch.object(qm, "ROOT", self.tmp):
                    return qm.write_rerun_record(rep, cand, self.R30, self.S30)
            finally:
                self.reviewed_spec.write_bytes(saved)

        self.assertIsNone(attempt())
        def edit(fn):
            spec = copy.deepcopy(good)
            fn(spec)
            return spec
        other_days = edit(lambda s: s["source_sha256"].update({d: "0" * 64 for d in list(s["source_sha256"])[:1]}))
        cases = {
            "names another spec file": (edit(lambda s: s["provenance"]["derived_from"].update(spec_file="tmp/mine.json")), None),
            "names the wrong hash": (edit(lambda s: s["provenance"]["derived_from"].update(spec_sha256="0" * 64)), None),
            "reviewed spec bytes changed": (None, b'{"kind": "q1_month_spec"}\n'),
            "reviewed spec absent": (None, b""),
            "different source hashes": (other_days, None),
            "different region": (edit(lambda s: s["region"].update(margin_km=11)), None),
            "another config key changed": (edit(lambda s: s["config"].update(coverage_radius_km=11)), None),
            "config hash not its config": (edit(lambda s: s.update(config_hash="0" * 16)), None),
            "threshold not changed": (edit(lambda s: s["config"].update(dark_gap_min_minutes=60)), None),
            "another key changed, hash recomputed": (edit(lambda s: (
                s["config"].update(coverage_radius_km=11),
                s.update(config_hash=cg.config_hash(cg._params(s["config"]))))), None),
            "threshold back to 60, hash recomputed": (edit(lambda s: (
                s["config"].update(dark_gap_min_minutes=60),
                s.update(config_hash=cg.config_hash(cg._params(s["config"]))))), None),
        }
        for name, (spec, reviewed) in cases.items():
            with self.subTest(name):
                if reviewed == b"":
                    saved = self.reviewed_spec.read_bytes()
                    self.reviewed_spec.unlink()
                    try:
                        with mock.patch.object(qm, "DOC", self.doc), mock.patch.object(qm, "ROOT", self.tmp):
                            cand = self.tmp / "cand.json"
                            cand.write_text(json.dumps(good))
                            why = qm.write_rerun_record(rep, cand, self.R30, self.S30)
                    finally:
                        self.reviewed_spec.write_bytes(saved)
                else:
                    why = attempt(spec, reviewed)
                self.assertIsNotNone(why)
                self.assertIn("reviewed", why)
                self.assertFalse(self.R30.exists() or self.S30.exists())

    def test_a_failed_record_write_leaves_no_spec_behind(self):
        """Review note 2 on #113: the spec and the record are written together or not at all."""
        rec, spec_out = self.R30, self.S30
        real_open = open

        def failing_open(path, *a, **k):
            if Path(path) == rec.resolve():
                raise OSError("disk full")
            return real_open(path, *a, **k)

        with mock.patch("builtins.open", side_effect=failing_open):
            with self.assertRaises(OSError):
                self.run_cli(self.argv(rec, spec_out))
        self.assertFalse(rec.exists() or spec_out.exists())
        self.assertEqual(self.run_cli(self.argv(rec, spec_out))[0], 3)  # and a clean retry still works

    def test_inside_docs_only_the_canonical_rerun_names(self):
        """#113 review nit: no other docs/ file can be the target, even one that does not exist yet."""
        other = self.docs / "gs14_completeness_2024_x.json"
        cases = {"record elsewhere in docs": (other, self.S30), "spec elsewhere in docs": (self.R30, other),
                 "names swapped": (self.S30, self.R30),
                 "wrong threshold in name": (self.docs / "q1_month_run_2024-02_dark_gap_45.json", self.S30),
                 "docs subfolder": (self.docs / "sub" / "q1_month_run_2024-02_dark_gap_30.json", self.S30)}
        for name, (rec, spec_out) in cases.items():
            with self.subTest(name):
                code, err = self.run_cli(self.argv(rec, spec_out))
                self.assertEqual(code, 2, err)
                self.assertIn("inside docs/ a re-run writes only", err)
                self.assertFalse(rec.exists() or spec_out.exists() or other.exists())
        out = self.tmp / "out"
        out.mkdir()
        self.assertEqual(self.run_cli(self.argv(out / "r.json", out / "s.json"))[0], 3)  # outside docs/: free
        self.assertTrue((out / "r.json").exists() and (out / "s.json").exists())

    def test_a_failed_check_writes_nothing(self):
        bad = copy.deepcopy(self.yarn)
        bad["events_total"] += 1
        (self.sub / "y.json").write_text(json.dumps(bad))
        rec, spec_out = self.R30, self.S30
        code, _ = self.run_cli(self.argv(rec, spec_out))
        self.assertEqual(code, 1)
        self.assertFalse(rec.exists() or spec_out.exists())

    def test_record_out_needs_a_derived_spec_and_write_doc_refuses_one(self):
        rec, spec_out = self.R30, self.S30
        self.assertEqual(self.run_cli(self.argv(rec, spec_out, "--write-doc"))[0], 2)
        self.assertEqual(self.doc.read_text(), self.doc_text)
        self.assertFalse(rec.exists())
        argv = self.argv(rec, spec_out)
        argv[argv.index("--spec") + 1] = str(self.spec60)
        self.assertEqual(self.run_cli(argv)[0], 2)  # a reviewed (non-derived) spec has no re-run record
        self.assertFalse(rec.exists())
        no_spec_out = self.argv(rec, spec_out)
        del no_spec_out[no_spec_out.index("--spec-out"):no_spec_out.index("--spec-out") + 2]
        self.assertEqual(self.run_cli(no_spec_out)[0], 2)

    def test_gs14_refuses_the_rerun_record(self):
        rec, spec_out = self.R30, self.S30
        self.run_cli(self.argv(rec, spec_out))
        record = json.loads(rec.read_text())
        spec_bytes = spec_out.read_bytes()
        reasons = gc.check_run(record, json.loads(spec_bytes), spec_bytes, baseline_days=28,
                               config_hash=SHARED_HASH, pilot_days={"2024-02": "2024-02-05"})
        self.assertIn("record is a threshold re-run, not a GS-14 month (PO release on #11)", reasons)
        self.assertIn("record status is not passed", reasons)
        self.assertIn("run used a different GS-06 config than the one checked against", reasons)
        # even a record forced to 'passed' stays refused by its kind
        forced = dict(record, status="passed", ok=True, config_hash=SHARED_HASH)
        self.assertIn("record is a threshold re-run, not a GS-14 month (PO release on #11)",
                      gc.check_run(forced, json.loads(spec_bytes), spec_bytes, baseline_days=28,
                                   config_hash=SHARED_HASH, pilot_days={"2024-02": "2024-02-05"}))


class TestRunnerPortability(unittest.TestCase):
    """The runner must run under macOS's bash 3.2 (review on #113): no bash-4-only constructs."""

    BASH4 = {"mapfile": r"\bmapfile\b", "readarray": r"\breadarray\b", "associative array": r"declare\s+-[a-zA-Z]*A",
             "case conversion": r"\$\{[A-Za-z_][A-Za-z0-9_]*(,,?|\^\^?)", "&>> redirection": r"&>>",
             "|& pipe": r"\|&", "coproc": r"\bcoproc\b", "globstar": r"globstar", "negative index": r"\[-[0-9]+\]\}"}

    def test_no_bash4_constructs_in_the_runner(self):
        import re
        code = "\n".join(line for line in (ROOT / "scripts/run_q1_spark_yarn.sh").read_text().splitlines()
                         if not line.lstrip().startswith("#"))
        for name, pattern in self.BASH4.items():
            with self.subTest(name):
                self.assertIsNone(re.search(pattern, code), name)

    def test_the_scan_finds_what_it_looks_for(self):
        import re
        samples = {"mapfile": "mapfile -t X < f", "readarray": "readarray X", "associative array": "declare -A M",
                   "case conversion": "echo ${x,,}", "&>> redirection": "cmd &>> log", "|& pipe": "a |& b",
                   "coproc": "coproc cat", "globstar": "shopt -s globstar", "negative index": "${a[-1]}"}
        for name, sample in samples.items():
            with self.subTest(name):
                self.assertIsNotNone(re.search(self.BASH4[name], sample), name)


FAKE_HDFS = textwrap.dedent('''\
    #!/usr/bin/env python3
    """hdfs dfs stand-in: hdfs://nn/<path> lives under $FAKE_FS/<path>; every call is logged."""
    import glob, os, shutil, sys
    fs = os.environ["FAKE_FS"]
    open(os.environ["FAKE_LOG"], "a").write(" ".join(sys.argv[1:]) + "\\n")
    def local(p):
        assert p.startswith("hdfs://nn/"), p
        return os.path.join(fs, p[len("hdfs://nn/"):])
    a = sys.argv[2:]
    if a[0] == "-test":
        sys.exit(0 if {"-e": os.path.exists, "-d": os.path.isdir, "-f": os.path.isfile}[a[1]](local(a[2])) else 1)
    if a[0] == "-mkdir":
        os.makedirs(local(a[-1]), exist_ok=True); sys.exit(0)
    if a[0] == "-put":
        shutil.copy(a[1], local(a[2])); sys.exit(0)
    if a[0] == "-cat":
        for p in sorted(glob.glob(local(a[1]))):
            sys.stdout.buffer.write(open(p, "rb").read())
        sys.exit(0)
    sys.exit(9)
''')

FAKE_SPARK = textwrap.dedent('''\
    #!/usr/bin/env python3
    """spark-submit stand-in: records its --input, writes an empty event set and a summary."""
    import json, os, sys
    a = sys.argv
    get = lambda k: a[a.index(k) + 1]
    fs = os.environ["FAKE_FS"]
    out = os.path.join(fs, get("--output")[len("hdfs://nn/"):], "events")
    os.makedirs(out)
    open(os.path.join(out, "_SUCCESS"), "w").close()
    open(os.path.join(out, "part-00000"), "w").close()
    json.dump({"input": get("--input")}, open(get("--summary"), "w"))
    open(os.environ["FAKE_LOG"], "a").write("spark-submit --input " + get("--input") + "\\n")
    print("submitted application_1_2")
''')


@unittest.skipUnless(shutil.which("bash") and shutil.which("sha256sum"), "needs bash and sha256sum")
class TestRunnerReuseRaw(unittest.TestCase):
    """scripts/run_q1_spark_yarn.sh --reuse-raw against stand-in hdfs and spark-submit."""

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.fs, self.work, binp = self.tmp / "fs", self.tmp / "work", self.tmp / "bin"
        for p in (self.fs, self.work, binp):
            p.mkdir()
        for name, body in (("hdfs", FAKE_HDFS), ("spark-submit", FAKE_SPARK)):
            (binp / name).write_text(body)
            (binp / name).chmod(0o755)
        self.log = self.tmp / "calls.log"
        # macOS ships bash 3.2, which has no mapfile/readarray (review on #113): switch them off here
        # so the runner is held to that on Linux CI as well.
        bash32 = self.tmp / "bash32.sh"
        bash32.write_text("enable -n mapfile readarray 2>/dev/null || true\n")
        self.env = dict(os.environ, PATH=f"{binp}{os.pathsep}{os.environ['PATH']}", FAKE_FS=str(self.fs),
                        FAKE_LOG=str(self.log), BASH_ENV=str(bash32))
        self.raw_rel = "user/me/ghost-ships/q1-spark/month-old/raw"
        (self.fs / self.raw_rel).mkdir(parents=True)
        self.raw = "hdfs://nn/" + self.raw_rel
        self.root = "hdfs://nn/user/me/ghost-ships/q1-spark/month-new"
        files = {}
        for day in ("2024-02-01", "2024-02-02"):
            data = f"bytes of {day}".encode()
            (self.fs / self.raw_rel / f"ais-{day}.csv.zst").write_bytes(data)
            files[day] = {"name": f"ais-{day}.csv.zst", "sha256": hashlib.sha256(data).hexdigest(),
                          "url": f"https://example.invalid/ais-{day}.csv.zst"}
        spec = {"files": files, "source_snapshot": "s" * 64}
        (self.work / "spec.json").write_text(json.dumps(spec))
        for name in ("ghost_ships.zip", "q1_spark_yarn.py"):
            (self.work / name).write_text("stand-in")

    def run_script(self, *extra, root=None):
        cmd = ["bash", str(ROOT / "scripts/run_q1_spark_yarn.sh"), "--root", root or self.root,
               "--spec", "spec.json", *extra]
        return subprocess.run(cmd, cwd=self.work, env=self.env, capture_output=True, text=True, timeout=60)

    def calls(self):
        return self.log.read_text().splitlines() if self.log.exists() else []

    def test_reuse_reads_the_old_raw_checks_every_byte_and_stages_nothing(self):
        res = self.run_script("--reuse-raw", self.raw)
        self.assertEqual(res.returncode, 0, res.stderr + res.stdout)
        calls = self.calls()
        self.assertFalse([c for c in calls if c.startswith("dfs -put")], calls)
        self.assertFalse([c for c in calls if c.startswith("dfs -mkdir")], calls)
        self.assertIn(f"spark-submit --input {self.raw}", calls)
        cats = [c for c in calls if c.startswith(f"dfs -cat {self.raw}/")]
        self.assertEqual(len(cats), 2)
        self.assertFalse(any(p.name.endswith(".zst") for p in self.work.iterdir()))  # nothing downloaded
        runner = json.loads((self.work / "q1-yarn-runner.json").read_text())
        self.assertEqual((runner["hdfs_root"], runner["raw_reused_from"]), (self.root, self.raw))
        self.assertEqual(runner["applications_in_log"], ["application_1_2"])
        for day, entry in runner["days"].items():
            self.assertEqual(entry["checks"], qp.REUSE_CHECKS)
            self.assertEqual(entry["read_from"], f"{self.raw}/ais-{day}.csv.zst")
            self.assertNotIn("uploaded_as", entry)

    def test_a_byte_difference_stops_before_spark(self):
        (self.fs / self.raw_rel / "ais-2024-02-02.csv.zst").write_bytes(b"changed")
        res = self.run_script("--reuse-raw", self.raw)
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("ais-2024-02-02.csv.zst", res.stderr)
        self.assertFalse([c for c in self.calls() if c.startswith("spark-submit")])
        self.assertFalse((self.work / "q1-yarn-runner.json").exists())

    def test_a_missing_raw_file_is_blocked_not_downloaded(self):
        (self.fs / self.raw_rel / "ais-2024-02-01.csv.zst").unlink()
        res = self.run_script("--reuse-raw", self.raw)
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("blocked", res.stderr)
        self.assertFalse([c for c in self.calls() if c.startswith("spark-submit") or c.startswith("dfs -put")])
        self.assertFalse(any(p.name.endswith(".zst") for p in self.work.iterdir()))

    def test_without_reuse_the_staged_path_is_unchanged(self):
        binp = self.tmp / "bin"
        (binp / "zstd").write_text("#!/bin/sh\nexit 0\n")
        (binp / "zstd").chmod(0o755)
        if not shutil.which("curl", path=self.env["PATH"]):
            (binp / "curl").write_text("#!/bin/sh\nexit 7\n")
            (binp / "curl").chmod(0o755)
        for day in ("2024-02-01", "2024-02-02"):  # local copies, so nothing is downloaded
            shutil.copy(self.fs / self.raw_rel / f"ais-{day}.csv.zst", self.work)
        res = self.run_script()
        self.assertEqual(res.returncode, 0, res.stderr + res.stdout)
        calls = self.calls()
        self.assertEqual(len([c for c in calls if c.startswith("dfs -put")]), 2)
        self.assertIn(f"spark-submit --input {self.root}/raw", calls)
        runner = json.loads((self.work / "q1-yarn-runner.json").read_text())
        self.assertNotIn("raw_reused_from", runner)
        for day, entry in runner["days"].items():
            self.assertEqual(entry["checks"], qp.RUNNER_CHECKS)
            self.assertEqual(entry["uploaded_as"], f"{self.root}/raw/ais-{day}.csv.zst")

    def test_an_unreadable_spec_stops_before_anything(self):
        (self.work / "spec.json").write_text("{not json")
        res = self.run_script("--reuse-raw", self.raw)
        self.assertEqual(res.returncode, 2, res.stderr)
        self.assertIn("cannot list the days", res.stderr)
        self.assertFalse([c for c in self.calls() if c.startswith("spark-submit") or c.startswith("dfs -cat")])

    def test_bad_reuse_dirs_are_refused(self):
        cases = {"missing dir": (self.raw + "-gone", "blocked"),
                 "inside the new root": (self.root + "/raw", "not under --root"),
                 "the new root itself": (self.root, "not under --root"),
                 "not hdfs": ("/tmp/raw", "--reuse-raw must be"), "relative": ("raw", "--reuse-raw must be"),
                 "trailing slash": (self.raw + "/", "--reuse-raw must be")}
        for name, (raw, why) in cases.items():
            with self.subTest(name):
                res = self.run_script("--reuse-raw", raw)
                self.assertEqual(res.returncode, 2, res.stderr)
                self.assertIn(why, res.stderr)
                self.assertFalse([c for c in self.calls() if c.startswith("spark-submit")])


if __name__ == "__main__":
    unittest.main()
