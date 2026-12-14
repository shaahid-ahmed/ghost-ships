"""GS-17 partial U3 slice: replay console over a paired GS-09 transitions export (PO on #18).

No real export exists yet (T4 adds ``--transitions-out``), so the console is exercised on a
clearly labelled synthetic fixture in the proposed format. Real GS-14/GS-05 files are read as is.
"""
import copy
import hashlib
import json
from pathlib import Path
import re
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))

from ghost_ships.ui import replay_u3 as u3  # noqa: E402
from test_ui_honesty import BANNED_STEMS, BANNED_WORDS  # noqa: E402

PAGE = ROOT / "dashboard/u3_replay.html"
GS14 = ROOT / "docs/gs14_completeness_2024.json"
GS05 = ROOT / "docs/gs05_publish_silver_day_run.json"


def fixture():
    receipt, text = u3.synthetic_fixture()
    return receipt, text.encode()


class TestExportPairing(unittest.TestCase):
    def test_fixture_pairs_and_is_labelled_synthetic(self):
        receipt, blob = fixture()
        doc = u3.build_snapshot(receipt, blob, synthetic=True)
        self.assertEqual(doc["data_provenance"], "SYNTHETIC_FIXTURE")
        self.assertTrue(doc["banner"].startswith("SYNTHETIC FIXTURE"))
        self.assertIn("not a real GS-09 export", doc["banner"])

    def test_a_real_export_is_never_pilot_sample_without_a_pinned_reviewed_receipt(self):
        receipt, blob = fixture()
        doc = u3.build_snapshot(receipt, blob, synthetic=False)
        self.assertEqual(doc["data_provenance"], "UNVERIFIED_RUN")
        self.assertIsNone(u3.ANCHOR)  # nothing reviewed and pinned yet

    def test_mismatched_or_failed_runs_are_refused(self):
        receipt, blob = fixture()
        fin = receipt["finalization"]
        cases = {
            "digest": (lambda r, b: (r, b + b"\n"), "sha256"),
            "count": (lambda r, b: (dict(r, transitions_export=dict(r["transitions_export"], count=1)), b), "line count"),
            "failed": (lambda r, b: (dict(r, status="failed"), b), "did not pass"),
            "check": (lambda r, b: (dict(r, checks=dict(r["checks"], batch_parity_matches_independent_recompute=False)), b), "did not pass"),
            "replay parity": (lambda r, b: (dict(r, replay=dict(r["replay"], batch_parity_matches_independent_recompute=False)), b), "batch parity"),
            "refused": (lambda r, b: (dict(r, finalization=dict(fin, refused=1)), b), "refused"),
            "error": (lambda r, b: (dict(r, finalization_error="boom"), b), "refused or failed"),
            "unbalanced": (lambda r, b: (dict(r, finalization=dict(fin, closed_gaps=fin["closed_gaps"] + 1)), b), "balance"),
            "censored count": (lambda r, b: (dict(r, finalization=dict(fin, censored=fin["censored"] + 1)), b), "seam dispositions"),
        }
        for name, (fn, msg) in cases.items():
            with self.subTest(name), self.assertRaisesRegex(ValueError, msg):
                u3.build_snapshot(*fn(copy.deepcopy(receipt), blob), synthetic=True)

    def test_counts_must_reconcile_with_the_receipt(self):
        receipt, blob = fixture()
        lines = [json.loads(x) for x in blob.decode().splitlines()]
        def rewrite(fn, patch=None):
            ls = copy.deepcopy(lines)
            fn(ls)
            b = "".join(json.dumps(x, sort_keys=True) + "\n" for x in ls).encode()
            r = copy.deepcopy(receipt)
            r["transitions_export"].update(sha256=hashlib.sha256(b).hexdigest(), count=len(ls),
                                           by_record=dict(Counter_(x.get("record") for x in ls)))
            if patch:
                patch(r)
            return r, b
        first = lambda ls, **kw: next(x for x in ls if all(x.get(k) == v for k, v in kw.items()))
        def evicted_counts(r):  # receipt agrees, so only the status guard can object
            r["replay"]["by_status"] = {"unknown": 3, "provisional": 1, "retracted": 1, "evicted": 1}
        cases = {
            "replay status count": (lambda ls: first(ls, status="provisional").__setitem__("status", "retracted"), None, "replay transitions by status"),
            "unknown disposition": (lambda ls: first(ls, disposition="held").__setitem__("disposition", "refused"), None, "not displayable"),
            "evicted": (lambda ls: first(ls, status="provisional").__setitem__("status", "evicted"), evicted_counts, "not emitted by the file replay"),
            "mmsi": (lambda ls: first(ls, record="replay").__setitem__("mmsi", "12"), None, "nine-digit"),
            "final without replay": (lambda ls: first(ls, disposition="final").__setitem__("alert_id", "f" * 32), None, "no replay closed-gap"),
            "held with alert": (lambda ls: first(ls, disposition="held").__setitem__("alert_id", "a" * 32), None, "held gaps have no alert_id"),
            "two outcomes": (lambda ls: ls.append(dict(first(ls, disposition="censored"))), None, "two seam outcomes"),
        }
        for name, (fn, patch, msg) in cases.items():
            with self.subTest(name), self.assertRaisesRegex(ValueError, msg):
                u3.build_snapshot(*rewrite(fn, patch), synthetic=True)


def rewrite(receipt, blob, fn, patch=None):
    """Edit export lines (and optionally the receipt), then re-pair digest and counts."""
    ls = [json.loads(x) for x in blob.decode().splitlines()]
    fn(ls)
    b = "".join(json.dumps(x, sort_keys=True) + "\n" for x in ls).encode()
    r = copy.deepcopy(receipt)
    by = Counter_(x.get("record") for x in ls)
    r["transitions_export"].update(sha256=hashlib.sha256(b).hexdigest(), count=len(ls), by_record=dict(by))
    if patch:
        patch(r)
    return r, b


def Counter_(it):
    from collections import Counter
    return Counter(it)


def first(ls, **kw):
    return next(x for x in ls if all(x.get(k) == v for k, v in kw.items()))


class TestReviewFixes(unittest.TestCase):
    """#100 review counterexamples (Shaahid and Aleena), one isolated case each."""

    def setUp(self):
        self.receipt, self.blob = fixture()

    def refuse(self, pair, msg):
        with self.assertRaisesRegex(ValueError, msg):
            u3.build_snapshot(*pair, synthetic=False)

    def test_receipt_source_must_match_the_export_envelope(self):
        for name, patch in {
            "day": lambda r: r["source"].__setitem__("day", "2023-12-31"),
            "window": lambda r: r["source"].__setitem__("window_start", "2023-12-31T00:00:00+00:00"),
            "snapshot": lambda r: r["source"].__setitem__("source_snapshot", "1" * 64),
            "rows": lambda r: r["rows"].__setitem__("total", 999),
            "config": lambda r: r.__setitem__("config_hash", "e" * 16),
        }.items():
            with self.subTest(name):
                r = copy.deepcopy(self.receipt)
                patch(r)
                self.refuse((r, self.blob), "envelope")

    def test_envelope_must_be_the_single_first_line(self):
        self.refuse(rewrite(self.receipt, self.blob, lambda ls: ls.pop(0)), "envelope")
        self.refuse(rewrite(self.receipt, self.blob, lambda ls: ls.append(ls.pop(0))), "envelope")
        self.refuse(rewrite(self.receipt, self.blob, lambda ls: ls.insert(1, dict(ls[0]))), "envelope")

    def test_every_record_falls_inside_the_bound_window(self):
        def outside(ls):  # a source-event time past the slice (window_end is source UTC)
            first(ls, disposition="held")["window_end"] = "2024-01-03T00:30:00+00:00"
        self.refuse(rewrite(self.receipt, self.blob, outside), "outside the export window")

    def test_day_must_be_the_utc_date_of_a_one_day_half_open_window(self):
        # Day relabelled on both sides (receipt and envelope agree): still refused.
        r = copy.deepcopy(self.receipt)
        r["source"]["day"] = "2024-01-01"
        def env_day(ls):
            ls[0]["day"] = "2024-01-01"
        self.refuse(rewrite(r, self.blob, env_day), "day")
        # Reversed or multi-day windows, relabelled consistently on both sides.
        for name, (ws, we) in {"reversed": ("2024-01-03T00:00:00+00:00", "2024-01-02T00:00:00+00:00"),
                               "two days": ("2024-01-02T00:00:00+00:00", "2024-01-04T00:00:00+00:00")}.items():
            with self.subTest(name):
                r = copy.deepcopy(self.receipt)
                r["source"].update(window_start=ws, window_end=we)
                def env(ls, ws=ws, we=we):
                    ls[0].update(window_start=ws, window_end=we)
                self.refuse(rewrite(r, self.blob, env), "window")

    def test_event_times_respect_the_exclusive_window_end(self):
        self.refuse(rewrite(self.receipt, self.blob,
                            lambda ls: first(ls, disposition="held").__setitem__("window_end", "2024-01-03T00:00:00+00:00")),
                    "outside the export window")

    def test_replay_at_is_on_the_replay_clock_not_the_source_clock(self):
        # 'at' is replay UTC (state.py); a source-clock 'at' is outside the replay range.
        self.refuse(rewrite(self.receipt, self.blob,
                            lambda ls: first(ls, status="retracted").__setitem__("at", "2024-01-02T07:21:00+00:00")),
                    "replay clock")
        # after the flush time base_clock + (last_event - first_event)
        self.refuse(rewrite(self.receipt, self.blob,
                            lambda ls: first(ls, status="retracted").__setitem__("at", "2026-12-15T00:00:00+00:00")),
                    "replay clock")

    def test_replay_clock_must_match_the_receipt_and_lie_in_the_window(self):
        r = copy.deepcopy(self.receipt)
        r["replay_clock"]["base_clock"] = "2026-12-15T00:00:00+00:00"
        self.refuse((r, self.blob), "envelope")
        def outside(ls):
            ls[0]["replay_clock"]["first_event"] = "2024-01-01T23:00:00+00:00"
        def patch(r):
            r["replay_clock"]["first_event"] = "2024-01-01T23:00:00+00:00"
        self.refuse(rewrite(self.receipt, self.blob, outside, patch), "replay_clock")

    def test_reversed_gap_intervals_are_refused(self):
        self.refuse(rewrite(self.receipt, self.blob,
                            lambda ls: first(ls, status="retracted").__setitem__("window_start", "2024-01-02T08:00:00+00:00")),
                    "interval")
        self.refuse(rewrite(self.receipt, self.blob,
                            lambda ls: first(ls, disposition="held").__setitem__("window_start", "2024-01-02T23:59:00+00:00")),
                    "interval")

    def test_replay_time_follows_its_gap(self):
        # Through the driver's own mapping (source = first_event + (at - base_clock)):
        # a closed gap is not announced before the report that closed it (gap 01:00-03:00) ...
        self.refuse(rewrite(self.receipt, self.blob,
                            lambda ls: first(ls, status="unknown").__setitem__("at", "2026-12-14T02:00:00+00:00")),
                    "before")
        # ... and a provisional alert does not precede the silence it reports (starts 20:00).
        self.refuse(rewrite(self.receipt, self.blob,
                            lambda ls: first(ls, status="provisional").__setitem__("at", "2026-12-14T19:00:00+00:00")),
                    "before")

    def test_a_linked_seam_outcome_must_be_the_same_vessel(self):
        self.refuse(rewrite(self.receipt, self.blob,
                            lambda ls: first(ls, disposition="censored").__setitem__("mmsi", "123456789")), "vessel")

    def test_coverage_must_be_canonical_and_complete(self):
        def invented(ls):
            first(ls, disposition="final")["coverage_status"] = "invented"
        def patch(r):
            r["finalization"]["by_coverage"]["unknown"] -= 1
        self.refuse(rewrite(self.receipt, self.blob, invented, patch), "coverage")

    def test_by_record_must_match_the_actual_records(self):
        r = copy.deepcopy(self.receipt)
        r["transitions_export"]["by_record"] = {"envelope": 1, "replay": 999, "seam": 0}
        self.refuse((r, self.blob), "by_record")

    def test_event_ids_follow_the_disposition(self):
        self.refuse(rewrite(self.receipt, self.blob,
                            lambda ls: first(ls, disposition="final").__setitem__("event_id", None)), "event_id")
        self.refuse(rewrite(self.receipt, self.blob,
                            lambda ls: first(ls, disposition="censored").__setitem__("event_id", "e" * 32)), "event_id")

    def test_a_real_replay_day_run_with_distinct_clocks_is_accepted(self):
        # Shaahid's #100 counterexample: the actual driver emits 'at' on a 2026 replay clock
        # for 2024 source windows. Its alerts must pass as they are.
        from test_replay_driver import BASE, CLOCK, SCENARIO, _receipts, _verified
        from ghost_ships.replay import driver as drv
        receipts = _receipts(SCENARIO)
        result = drv.replay_day(_verified(), receipts, min_gap_seconds=3600, allowed_lateness_seconds=900,
                                base_clock=CLOCK, window_seconds=3600)
        iso = lambda t: None if t is None else t.isoformat()
        alerts = result.alerts
        self.assertTrue(alerts)
        self.assertTrue(all(a.at.year == 2026 and a.window_start.year == 2024 for a in alerts))
        first_e = min(r.event_time_utc for r in receipts)
        last_e = max(r.event_time_utc for r in receipts)
        day = BASE.date().isoformat()
        source = {"day": day, "source_generation": "driver-test", "source_snapshot": "a" * 64,
                  "window_start": BASE.isoformat(), "window_end": (BASE + __import__("datetime").timedelta(days=1)).isoformat()}
        clock = {"base_clock": CLOCK.isoformat(), "first_event": first_e.isoformat(), "last_event": last_e.isoformat()}
        rows = {"total": len(receipts), "clean": len(receipts)}
        lines = [{"record": "envelope", "schema": u3.EXPORT_SCHEMA, **source, "config_hash": "b" * 16,
                  "rows": rows, "replay_clock": clock}]
        lines += [{"record": "replay", "status": a.status, "mmsi": a.mmsi, "alert_id": a.alert_id,
                   "window_start": iso(a.window_start), "window_end": iso(a.window_end), "at": iso(a.at)}
                  for a in alerts]
        # A synthetic seam layer on top of the real replay alerts (the seam is not under test here).
        seam = []
        for a in alerts:
            if a.status == "unknown":
                seam.append({"record": "seam", "disposition": "final", "mmsi": a.mmsi, "alert_id": a.alert_id,
                             "event_id": "e" + a.alert_id[1:], "window_start": iso(a.window_start),
                             "window_end": iso(a.window_end), "coverage_status": "unknown"})
            elif a.status == "provisional":
                seam.append({"record": "seam", "disposition": "censored", "mmsi": a.mmsi, "alert_id": a.alert_id,
                             "event_id": None, "window_start": iso(a.window_start), "window_end": None,
                             "coverage_status": "unknown"})
        lines += seam
        blob = "".join(json.dumps(x, sort_keys=True) + "\n" for x in lines).encode()
        by_status = dict(Counter_(a.status for a in alerts))
        finals = sum(x["disposition"] == "final" for x in seam)
        receipt = {"status": "passed", "checks": {"batch_parity_matches_independent_recompute": True},
                   "finalization": {"by_coverage": {"supported": 0, "coverage_drop": 0, "unknown": finals},
                                    "censored": sum(x["disposition"] == "censored" for x in seam),
                                    "closed_gaps": finals, "finalized": finals, "held": 0, "refused": 0},
                   "finalization_error": None,
                   "metrics": {"acquisition_seconds": 0.1, "processing_seconds": 0.1, "finalization_seconds": 0.1},
                   "replay": {"batch_parity_matches_independent_recompute": True, "by_status": by_status,
                              "transitions_total": len(alerts)},
                   "source": source, "rows": rows, "config_hash": "b" * 16, "replay_clock": clock,
                   "transitions_export": {"schema": u3.EXPORT_SCHEMA, "sha256": hashlib.sha256(blob).hexdigest(),
                                          "count": len(lines), "by_record": dict(Counter_(x["record"] for x in lines))}}
        doc = u3.build_snapshot(receipt, blob, synthetic=False)
        self.assertEqual(doc["data_provenance"], "UNVERIFIED_RUN")
        self.assertEqual(sum(len(a["replay"]) for a in doc["feed"]), len(alerts))

    def test_timestamps_must_be_real_utc_calendar_times(self):
        self.refuse(rewrite(self.receipt, self.blob,
                            lambda ls: first(ls, status="retracted").__setitem__("at", "2026-02-30T00:00:00+00:00")),
                    "UTC timestamp")


class TestFeed(unittest.TestCase):
    def setUp(self):
        receipt, blob = fixture()
        self.receipt = receipt
        self.doc = u3.build_snapshot(receipt, blob, synthetic=True)

    def test_dispositions_stay_separate_and_link_only_by_alert_id(self):
        feed = self.doc["feed"]
        finals = [a for a in feed if a["seam"] and a["seam"]["disposition"] == "final"]
        self.assertTrue(finals)
        for a in finals:  # a final links to the replay's closed-gap alert with the same id
            self.assertEqual([t["status"] for t in a["replay"]], ["unknown"])
            self.assertEqual(a["seam"]["alert_id"], a["alert_id"])
        self.assertTrue(any(a["seam"] is None for a in feed))  # provisional still open: no outcome
        self.assertEqual(len(self.doc["held"]), self.receipt["finalization"]["held"])
        self.assertTrue(all(h["alert_id"] is None for h in self.doc["held"]))

    def test_phase_runtimes_are_per_run_and_never_called_latency(self):
        pr = self.doc["phase_runtimes"]
        self.assertEqual(set(pr["seconds"]), {"acquisition", "processing", "finalization"})
        self.assertEqual(pr["seconds"]["finalization"], self.receipt["metrics"]["finalization_seconds"])
        self.assertIn("per run", pr["note"])
        self.assertIn("not event-to-alert delays", pr["note"])
        self.assertNotIn("finalization_seconds", json.dumps(self.doc["feed"]))

    def test_eviction_is_stated_as_not_modelled(self):
        self.assertEqual(self.doc["eviction"], "eviction not modeled in this bounded file replay")
        self.assertNotIn("evicted", json.dumps(self.doc["feed"]))

    def test_counts_match_the_receipt(self):
        c = self.doc["counts"]
        self.assertEqual(c["replay_by_status"], self.receipt["replay"]["by_status"])
        f = self.receipt["finalization"]
        self.assertEqual(c["seam_by_disposition"], {"final": f["finalized"], "censored": f["censored"], "held": f["held"]})


class TestDayPanel(unittest.TestCase):
    def test_real_gs14_and_gs05_files_are_separate_sources(self):
        panel = u3.day_panel(json.loads(GS14.read_text()), [json.loads(GS05.read_text())])
        g = panel["gs14"]
        self.assertEqual(g["headline"], "INCOMPLETE: 29 of 366 days evaluated")
        self.assertIn("complete only if every day of the year", g["rule"])
        self.assertEqual((g["evaluated"], g["missing"]), (29, 337))
        self.assertEqual(panel["gs05"]["published"], [{"day": "2024-01-02", "generation": "silver-2024-01-02",
                                                        "source_snapshot": json.loads(GS05.read_text())["source_snapshot"]}])
        days = {d["day"]: d for d in panel["days"]}
        self.assertEqual(len(days), 366)
        self.assertEqual(days["2024-01-02"], {"day": "2024-01-02", "gs14": "no accepted run", "gs05": "published"})
        self.assertEqual(days["2024-02-05"], {"day": "2024-02-05", "gs14": "evaluated",
                                              "gs05": "no publication in supplied receipts"})
        self.assertNotIn("PARTIAL", json.dumps(panel))
        self.assertNotIn("absent", json.dumps(panel).lower())

    def test_unrecognised_gs14_files_become_a_fault_not_a_guess(self):
        base = json.loads(GS14.read_text())
        m = base["missing_days"]
        dup_missing = dict(base, missing_days=m[:-1] + [m[0]])
        bad_date = dict(base, missing_days=m[:-1] + ["2024-13-45"])
        no_rule = {k: v for k, v in base.items() if k != "rule"}
        no_hash = {k: v for k, v in base.items() if k != "config_hash"}
        for name, change in (("kind", {"kind": "other"}), ("year", {"year": 2023}),
                             ("sum", {"days_expected": 365}),
                             ("expected not 366", {"days_expected": 365, "days_evaluated_once": 28}),
                             ("duplicate missing day", dup_missing), ("invalid date", bad_date),
                             ("complete with missing", {"status": "complete"}),
                             ("status word", {"status": "mostly"}),
                             ("missing rule", None), ("missing config_hash", None)):
            if name == "missing rule":
                change, base_ = {}, no_rule
            elif name == "missing config_hash":
                change, base_ = {}, no_hash
            else:
                base_ = base
            with self.subTest(name):
                panel = u3.day_panel(dict(base_, **change), [])
                self.assertIn("fault", panel["gs14"])
                self.assertNotIn("headline", panel["gs14"])
                self.assertEqual(panel["days"], [])

    def test_only_passed_present_gs05_generations_count_as_published(self):
        run = json.loads(GS05.read_text())
        for bad in ({"status": "failed"}, {"generation_present": False}):
            with self.subTest(bad):
                panel = u3.day_panel(json.loads(GS14.read_text()), [dict(run, **bad)])
                self.assertEqual(panel["gs05"]["published"], [])

    def test_a_valid_checker_output_with_a_duplicated_day_is_shown_not_faulted(self):
        base = json.loads(GS14.read_text())
        dup = "2024-02-10"
        g = dict(base, days_evaluated_once=base["days_evaluated_once"] - 1,
                 duplicated_days={dup: ["q1_month_run.json", "other_run.json"]})
        panel = u3.day_panel(g, [])
        self.assertNotIn("fault", panel["gs14"])
        days = {d["day"]: d for d in panel["days"]}
        self.assertEqual(days[dup]["gs14"], "evaluated by more than one run")
        self.assertEqual(sum(d["gs14"] == "evaluated" for d in panel["days"]), g["days_evaluated_once"])
        self.assertEqual(panel["gs14"]["duplicated"], 1)

    def test_problems_and_rejected_runs_are_shown(self):
        base = json.loads(GS14.read_text())
        panel = u3.day_panel(dict(base, problems=["one problem"], runs_rejected={"x.json": "bad spec"}), [])
        self.assertEqual(panel["gs14"]["problems"], ["one problem"])
        self.assertEqual(panel["gs14"]["runs_rejected"], {"x.json": "bad spec"})

    def test_one_receipt_proves_one_published_day_not_the_rest(self):
        panel = u3.day_panel(json.loads(GS14.read_text()), [json.loads(GS05.read_text())])
        self.assertEqual({d["gs05"] for d in panel["days"]}, {"published", "no publication in supplied receipts"})
        self.assertNotIn("not published", json.dumps(panel))

    def test_december_baseline_days_never_count(self):
        panel = u3.day_panel(json.loads(GS14.read_text()), [])
        self.assertTrue(all(d["day"].startswith("2024-") for d in panel["days"]))


class TestCli(unittest.TestCase):
    def test_synthetic_build_writes_a_labelled_snapshot(self):
        import subprocess
        with tempfile.TemporaryDirectory() as d:
            out = Path(d) / "u3.json"
            r = subprocess.run([sys.executable, str(ROOT / "scripts/build_u3_snapshot.py"), "--synthetic",
                                "--out", str(out)], capture_output=True, text=True, cwd=ROOT)
            self.assertEqual(r.returncode, 0, r.stderr)
            doc = json.loads(out.read_text())
            self.assertEqual(doc["data_provenance"], "SYNTHETIC_FIXTURE")
            self.assertEqual(doc["days"]["gs14"]["headline"], "INCOMPLETE: 29 of 366 days evaluated")

    def test_real_export_needs_its_paired_receipt(self):
        import subprocess
        receipt, blob = fixture()
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "r.json").write_text(json.dumps(receipt))
            (Path(d) / "e.jsonl").write_bytes(blob + b"\n")
            out = Path(d) / "u3.json"
            r = subprocess.run([sys.executable, str(ROOT / "scripts/build_u3_snapshot.py"), "--receipt",
                                str(Path(d) / "r.json"), "--export", str(Path(d) / "e.jsonl"), "--out", str(out)],
                               capture_output=True, text=True, cwd=ROOT)
            self.assertEqual(r.returncode, 1)
            self.assertFalse(out.exists())

    def test_a_pinned_reviewed_receipt_is_the_only_way_to_pilot_sample(self):
        from unittest import mock
        sys.path.insert(0, str(ROOT / "scripts"))
        import build_u3_snapshot as cli
        receipt, blob = fixture()
        with tempfile.TemporaryDirectory() as d:
            rp, ep = Path(d) / "r.json", Path(d) / "e.jsonl"
            rp.write_text(json.dumps(receipt))
            ep.write_bytes(blob)
            with mock.patch.object(u3, "ANCHOR", hashlib.sha256(rp.read_bytes()).hexdigest()):
                self.assertEqual(cli.main(["--receipt", str(rp), "--export", str(ep), "--out", str(Path(d) / "a.json")]), 0)
            self.assertEqual(json.loads((Path(d) / "a.json").read_text())["data_provenance"], "PILOT_SAMPLE")
            with mock.patch.object(u3, "ANCHOR", "0" * 64):
                cli.main(["--receipt", str(rp), "--export", str(ep), "--out", str(Path(d) / "b.json")])
            self.assertEqual(json.loads((Path(d) / "b.json").read_text())["data_provenance"], "UNVERIFIED_RUN")

    def test_snapshot_is_owner_only_from_creation_and_never_silently_replaced(self):
        from unittest import mock
        import os as os_
        sys.path.insert(0, str(ROOT / "scripts"))
        import build_u3_snapshot as cli
        with tempfile.TemporaryDirectory() as d:
            out = Path(d) / "u3.json"
            with mock.patch.object(os_, "chmod", lambda *a, **k: None):  # no after-the-fact chmod
                self.assertEqual(cli.main(["--synthetic", "--out", str(out)]), 0)
            self.assertEqual(out.stat().st_mode & 0o777, 0o600)
            other = Path(d) / "race.json"
            other.write_text("someone else")  # created by another writer
            # Even if an existence check were fooled (a race), exclusive creation must refuse.
            with mock.patch.object(Path, "exists", lambda self_: False):
                self.assertEqual(cli.main(["--synthetic", "--out", str(other)]), 1)
            self.assertEqual(other.read_text(), "someone else")
            self.assertEqual(cli.main(["--synthetic", "--out", str(out), "--overwrite"]), 0)
            self.assertEqual(out.stat().st_mode & 0o777, 0o600)
            self.assertIn("SYNTHETIC_FIXTURE", out.read_text())

    def test_default_snapshot_path_is_git_ignored(self):
        import subprocess
        r = subprocess.run(["git", "check-ignore", "-q", "dashboard/data/u3_replay.json"], cwd=ROOT)
        self.assertEqual(r.returncode, 0)


def check_page(html):
    for needed in ("provenance-banner", "NO SNAPSHOT LOADED", "data/u3_replay.json", "SYNTHETIC_FIXTURE",
                   "UNVERIFIED_RUN", "PILOT_SAMPLE", "phase runtime", "eviction not modeled in this bounded file replay",
                   "file replay", "day-panel", "f-disposition", "held", "censored", "provisional", "retracted",
                   "No Global Fishing Watch data", "partial U3 slice"):
        if needed not in html:
            raise ValueError(f"page missing required element: {needed}")
    low = html.lower()
    for word in BANNED_WORDS + ("live feed is", "real-time", "latency"):
        if re.search(rf"\b{re.escape(word)}\b", low):
            raise ValueError(f"page uses disallowed wording: {word}")
    for stem in BANNED_STEMS:
        if stem in low:
            raise ValueError(f"page uses accusatory language: {stem}")
    if "evicted" in low:
        raise ValueError("page must not show an eviction state the replay does not emit")
    return True


class TestPage(unittest.TestCase):
    def test_page_meets_requirements(self):
        self.assertTrue(check_page(PAGE.read_text()))

    def test_rejects_latency_wording_and_invented_eviction(self):
        html = PAGE.read_text()
        for extra in ("<p>alert latency</p>", "<p>evicted</p>", "<p>caught</p>"):
            with self.subTest(extra), self.assertRaises(ValueError):
                check_page(html + extra)


SELFTEST = r"""
<script>
(function(){
  function run(){
    if (!doc) return setTimeout(run, 30);
    const out = {};
    out.banner = document.getElementById('provenance-banner').textContent;
    out.red = document.getElementById('provenance-banner').classList.contains('error');
    out.rows = document.querySelectorAll('#feed tr').length;
    out.inject_nodes = document.querySelectorAll('#feed b').length;
    out.inject_text = document.getElementById('feed').textContent.includes('<b>BENIGN-MARKUP</b>');
    out.runtimes = document.getElementById('runtimes').textContent;
    out.headline = document.getElementById('day-headline').textContent;
    out.day_cells = document.querySelectorAll('#day-panel [data-day]').length;
    const f = document.getElementById('f-disposition'); f.value = 'held'; f.dispatchEvent(new Event('input'));
    out.held_rows = document.querySelectorAll('#feed tr').length;
    const pre = document.createElement('pre'); pre.id = 'selftest'; pre.textContent = JSON.stringify(out);
    document.body.appendChild(pre);
  }
  run();
})();
</script>
"""


@unittest.skipUnless(__import__("test_ui_u1").find_chrome(), "no headless Chrome/Chromium available")
class TestBrowser(unittest.TestCase):
    def test_fixture_renders_feed_runtimes_and_days(self):
        import functools
        import http.server
        import subprocess
        import threading
        from test_ui_u1 import find_chrome
        receipt, blob = fixture()
        doc = u3.build_snapshot(receipt, blob, synthetic=True)
        doc["feed"][0]["mmsi"] = "<b>BENIGN-MARKUP</b>"  # a hand-edited snapshot
        with tempfile.TemporaryDirectory() as d:
            site = Path(d) / "site"
            (site / "data").mkdir(parents=True)
            (site / "u3_replay.html").write_text(PAGE.read_text().replace("</body>", SELFTEST + "</body>"))
            (site / "data/u3_replay.json").write_text(json.dumps(doc))
            handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(site))
            handler.log_message = lambda *a: None
            srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
            threading.Thread(target=srv.serve_forever, daemon=True).start()
            self.addCleanup(srv.server_close)
            self.addCleanup(srv.shutdown)
            r = subprocess.run([find_chrome(), "--headless=new", "--disable-gpu", "--no-sandbox",
                                f"--user-data-dir={d}/profile", "--virtual-time-budget=6000", "--dump-dom",
                                f"http://127.0.0.1:{srv.server_address[1]}/u3_replay.html"],
                               capture_output=True, text=True, timeout=90)
            m = re.search(r'<pre id="selftest">(.*?)</pre>', r.stdout, re.S)
            self.assertIsNotNone(m, r.stderr[-2000:])
            import html as h
            out = json.loads(h.unescape(m.group(1)))
        self.assertTrue(out["banner"].startswith("SYNTHETIC FIXTURE"))
        self.assertTrue(out["red"])
        self.assertEqual(out["rows"], len(doc["feed"]) + len(doc["held"]))
        self.assertIn("phase runtime", out["runtimes"])
        self.assertEqual(out["headline"], "INCOMPLETE: 29 of 366 days evaluated")
        self.assertEqual(out["day_cells"], 366)
        self.assertEqual(out["held_rows"], len(doc["held"]))
        self.assertEqual(out["inject_nodes"], 0)
        self.assertTrue(out["inject_text"])


if __name__ == "__main__":
    unittest.main()
