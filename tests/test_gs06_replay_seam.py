"""GS-06 side of the GS-09 seam: real file replay -> adapter, exact parity with coverage_gaps.detect.

Synthetic fixtures only. The T4 alert-ID change (closed unknown gets a scope-bound episode_id
from the gap-start observation rather than None) is now on main; the former stand-in and its
signal test have been removed.
"""
from __future__ import annotations

import dataclasses
import json
from datetime import datetime, timezone
from pathlib import Path
import re
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.detectors import coverage_gaps as cg  # noqa: E402
from ghost_ships.detectors import gs06_replay_seam as seam  # noqa: E402
from ghost_ships.detectors.gs06_replay_seam import HeardRow, SeamError  # noqa: E402
from ghost_ships.lake.event_identity import IdentityScope, Observation, episode_id  # noqa: E402
from ghost_ships.replay import driver as drv  # noqa: E402

DAY, WEEK = 86400, 7 * 86400
T0 = int(datetime(2024, 2, 5, 10, 0, tzinfo=timezone.utc).timestamp())
GAP = 2 * 3600
LAT, LON = 40.50, -73.90
FOCAL = "367000001"
SNAP = "b" * 64
ID_FIELDS = ("event_id", "alert_id", "oracle_event_id", "oracle_alert_id", "event_aliases")


def load_cfg():
    cfg = {}
    for line in (ROOT / "configs/config.yaml").read_text().splitlines():
        m = re.match(r"^([a-z_]+):\s*([0-9.]+)\s*(#.*)?$", line)
        if m:
            cfg[m.group(1)] = float(m.group(2)) if "." in m.group(2) else int(m.group(2))
    return cfg


CFG = load_cfg()
MIN_GAP_S = CFG["dark_gap_min_minutes"] * 60


def scope(snapshot=SNAP, cfg=CFG):
    return IdentityScope(snapshot, cg.config_hash(cg._params(cfg)), cg.DETECTOR, cg.DETECTOR_VERSION)


def days_between(a, b):
    out, t = set(), a - a % DAY
    while t < b:
        out.add(cg._day(t))
        t += DAY
    return out


WIN = (T0 - 29 * DAY, T0 + 2 * DAY)
ALL_DAYS = days_between(*WIN)


def scenario(now=8, base=8, weeks=4, gap=GAP):
    """coverage_gaps test fixture as (mmsi, t, lat, lon): one focal gap, peers now and in prior weeks."""
    rx = [(FOCAL, t, LAT, LON) for t in range(T0 - 1800, T0 + 1, 60)]
    rx += [(FOCAL, t, LAT, LON + 0.01) for t in range(T0 + gap, T0 + gap + 1800, 60)]

    def peers(n, t0, t1):
        return [(f"3670{100 + i:05d}", t, LAT + 0.001 * i, LON) for i in range(n) for t in range(t0, t1, 300)]
    rx += peers(now, T0 - 1800, T0 + gap + 1800)
    for k in range(1, weeks + 1):
        rx += peers(base, T0 - k * WEEK - 1800, T0 + gap + 1800 - k * WEEK)
    return rx


def with_quiet(points):
    """Add a vessel heard only early in the gap day: the replay gives it a trailing provisional."""
    return points + [("367099001", T0 - 6 * 3600 + 60 * i, LAT, LON + 0.02) for i in range(3)]


def heard(points):
    return [HeardRow(m, t, f"row-{i:06d}", lat, lon) for i, (m, t, lat, lon) in enumerate(points)]


def detect(rows, days=ALL_DAYS):
    return cg.detect([cg.Receipt(r.mmsi, r.t, r.lat, r.lon) for r in rows], CFG, window_start=WIN[0],
                     window_end=WIN[1], available_days=days, source_snapshot=SNAP)


def replay(rows, lateness=0, snapshot=SNAP):
    s = scope(snapshot)
    result = drv.replay_day(drv.VerifiedSource(snapshot, s), seam.as_replay_receipts(rows, snapshot),
                            min_gap_seconds=MIN_GAP_S, allowed_lateness_seconds=lateness,
                            base_clock=datetime(2026, 1, 1, tzinfo=timezone.utc), window_seconds=6 * 3600)
    return list(result.alerts)


def adapt(rows, alerts=None, *, lateness=0, days=ALL_DAYS, snapshot=SNAP, cfg=CFG):
    s = scope(snapshot)
    if alerts is None:
        alerts = list(replay(rows, lateness, snapshot))
    return seam.finalize_replay(s, cfg, rows, alerts, window_start=WIN[0], window_end=WIN[1],
                                available_days=days, allowed_lateness_seconds=lateness)


def strip(e):
    return {k: v for k, v in e.items() if k not in ID_FIELDS}


class TestParityWithDetect(unittest.TestCase):
    def assert_parity(self, rows, days=ALL_DAYS):
        expected = detect(rows, days)
        got = adapt(rows, days=days)
        self.assertEqual(got["held"], [])
        self.assertEqual([strip(e) for e in got["events"]], [strip(e) for e in expected])
        for g, e in zip(got["events"], expected):
            if e["status"] == "final":  # the oracle's own ID survives exactly
                self.assertEqual(g["oracle_event_id"], e["event_id"])
            else:
                self.assertEqual((e["status"], g["oracle_alert_id"]), ("censored", e["alert_id"]))
        return got["events"], expected

    def focal_final(self, events):
        return [e for e in events if e["participants"] == [FOCAL] and e["status"] == "final"][0]

    def test_supported_gap(self):
        got, _ = self.assert_parity(heard(scenario()))
        self.assertEqual(self.focal_final(got)["coverage_status"], "supported")

    def test_coverage_drop(self):
        got, _ = self.assert_parity(heard(scenario(now=1)))
        self.assertEqual(self.focal_final(got)["coverage_status"], "coverage_drop")

    def test_sparse_peers_stay_unknown(self):
        got, _ = self.assert_parity(heard(scenario(now=4, base=4)))
        e = self.focal_final(got)
        self.assertEqual((e["coverage_status"], e["evidence"]["reasons"]), ("unknown", ["sparse_peers"]))

    def test_every_vessel_and_status_matches(self):
        got, expected = self.assert_parity(heard(scenario()))
        self.assertGreater(len({e["participants"][0] for e in expected}), 5)
        self.assertEqual({e["status"] for e in got}, {"final", "censored"})

    def test_missing_baseline_day(self):
        missing = cg._day(T0 - WEEK)
        rows = [r for r in heard(scenario()) if cg._day(r.t) != missing]
        got, _ = self.assert_parity(rows, ALL_DAYS - {missing})
        e = self.focal_final(got)
        self.assertEqual(e["coverage_status"], "unknown")
        self.assertIn("insufficient_baseline", e["evidence"]["reasons"])

    def test_gap_across_a_missing_day(self):
        start = T0 - T0 % DAY + DAY - 1800            # 23:30 on the gap day
        end = start + DAY + 3600                        # 00:30 two days later
        missing = cg._day(start + DAY)
        points = [(FOCAL, start, LAT, LON), (FOCAL, end, LAT, LON + 0.01)]
        got, _ = self.assert_parity(heard(points), ALL_DAYS - {missing})
        e = self.focal_final(got)
        self.assertEqual(e["coverage_status"], "unknown")
        self.assertIn("ingestion_hole", e["evidence"]["reasons"])


class TestSameTimeConflict(unittest.TestCase):
    def test_conflict_is_classified_by_detect_but_refused_by_replay_and_seam(self):
        rows = heard(scenario()) + [HeardRow(FOCAL, T0, "row-conflict", LAT + 0.2, LON)]
        e = [x for x in detect(rows) if x["participants"] == [FOCAL] and x["status"] == "final"][0]
        self.assertIn("endpoint_conflict", e["evidence"]["reasons"])
        with self.assertRaises(ValueError):
            replay(rows)  # the file replay fails closed, so there is no alert to finalize
        with self.assertRaisesRegex(SeamError, "same-time"):
            adapt(rows, alerts=[])

    def test_exact_duplicate_row_is_not_a_conflict(self):
        rows = heard(scenario())
        rows.append(rows[0])
        self.assertEqual([strip(e) for e in adapt(rows)["events"]], [strip(e) for e in detect(rows)])


class TestIdentity(unittest.TestCase):
    def test_canonical_id_comes_from_finalize_window_and_maps_the_replay_alert(self):
        rows = heard(scenario())
        s = scope()
        alerts = {(a.mmsi, a.window_start): a for a in replay(rows)}
        key = {(r.mmsi, r.t): r.row_key for r in rows}
        for e in (x for x in adapt(rows)["events"] if x["status"] == "final"):
            mmsi, t = e["participants"][0], int(datetime.fromisoformat(e["window_start"].replace("Z", "+00:00")).timestamp())
            start = (Observation(datetime.fromtimestamp(t, tz=timezone.utc), key[(mmsi, t)]),)
            self.assertEqual(e["event_id"], episode_id(s, (mmsi,), start, kind="event"))
            self.assertEqual(e["alert_id"], alerts[(mmsi, start[0].at)].alert_id)
            self.assertNotEqual(e["event_id"], e["alert_id"])
            self.assertEqual(e["event_aliases"], [])

    def test_ids_are_stable_and_bound_to_the_snapshot(self):
        rows = heard(scenario())
        ids = lambda snap: [(e["event_id"], e["alert_id"]) for e in adapt(rows, snapshot=snap)["events"]]  # noqa: E731
        self.assertEqual(ids(SNAP), ids(SNAP))
        other = ids("c" * 64)
        self.assertTrue(all(a != b for a, b in zip(ids(SNAP), other)))

    def test_provisional_and_censored_share_the_recipe(self):
        rows = heard(with_quiet(scenario()))
        provisional = {a.mmsi: a.alert_id for a in replay(rows) if a.status == "provisional"}
        censored = {e["participants"][0]: e["alert_id"] for e in adapt(rows)["events"] if e["status"] == "censored"}
        self.assertTrue(provisional)
        for mmsi, alert_id in provisional.items():
            self.assertEqual(censored[mmsi], alert_id)


class TestDependencyAndRelease(unittest.TestCase):
    def test_replay_closed_gaps_carry_the_po_alert_id(self):
        rows = heard(scenario())
        s = scope()
        key = {(r.mmsi, r.t): r.row_key for r in rows}
        closed = [a for a in replay(rows) if a.status == "unknown"]
        self.assertTrue(closed)
        for a in closed:
            obs = Observation(a.window_start, key[(a.mmsi, int(a.window_start.timestamp()))])
            self.assertEqual(a.alert_id, episode_id(s, (a.mmsi,), (obs,), kind="alert"))

    def test_closed_gap_without_alert_id_is_still_refused(self):
        rows = heard(scenario())
        alerts = [dataclasses.replace(a, alert_id=None) if a.status == "unknown" else a for a in replay(rows)]
        with self.assertRaisesRegex(SeamError, "no alert_id"):
            adapt(rows, alerts=alerts)

    def test_lateness_holds_are_accounted_not_lost(self):
        rows = heard(scenario())
        lateness = 3 * 3600
        got = adapt(rows, lateness=lateness)
        finals = [e for e in detect(rows) if e["status"] == "final"]
        released = {(e["participants"][0], e["window_start"]) for e in got["events"] if e["status"] == "final"}
        held = {(h["mmsi"], h["window_start"]) for h in got["held"]}
        self.assertTrue(held and released and not held & released)
        self.assertEqual(held | released, {(e["participants"][0], e["window_start"]) for e in finals})
        self.assertIn((FOCAL, cg._iso(T0)), held)  # focal's return is 30 min before its last receipt


class TestFailsClosed(unittest.TestCase):
    def setUp(self):
        self.rows = heard(with_quiet(scenario()))
        self.alerts = list(replay(self.rows))
        self.closed = next(i for i, a in enumerate(self.alerts) if a.status == "unknown" and a.mmsi == FOCAL)

    def refused(self, alerts=None, rows=None, msg="", **kw):
        with self.assertRaisesRegex(SeamError, msg):
            adapt(self.rows if rows is None else rows, self.alerts if alerts is None else alerts, **kw)

    def with_closed(self, **changes):
        alerts = list(self.alerts)
        alerts[self.closed] = dataclasses.replace(alerts[self.closed], **changes)
        return alerts

    def test_baseline_accepts_live_replay_alerts(self):
        self.assertTrue(adapt(self.rows, self.alerts)["events"])

    def test_wrong_alert_id(self):
        self.refused(self.with_closed(alert_id="d" * 64), msg="PO-decided")

    def test_foreign_snapshot(self):
        self.refused(self.with_closed(source_snapshot="e" * 64), msg="snapshot")

    def test_gap_not_in_the_receipts(self):
        bad = self.alerts[self.closed].window_end.replace(minute=7)
        self.refused(self.with_closed(window_end=bad), msg="not a closed gap")

    def test_sub_second_window(self):
        bad = self.alerts[self.closed].window_end.replace(microsecond=5)
        self.refused(self.with_closed(window_end=bad), msg="whole UTC second")

    def test_dropped_gap(self):
        self.refused(self.alerts[:self.closed] + self.alerts[self.closed + 1:], msg="did not release")

    def test_duplicate_gap(self):
        self.refused(self.alerts + [self.alerts[self.closed]], msg="twice")

    def test_retracted_status(self):
        self.refused(self.with_closed(status="retracted"), msg="not expected")

    def test_wrong_lateness_claim(self):
        self.refused(lateness=3 * 3600, msg="withholds")

    def test_wrong_config_scope(self):
        cfg = dict(CFG, coverage_min_distinct_peers=CFG["coverage_min_distinct_peers"] + 1)
        self.refused(cfg=cfg, msg="config")

    def test_receipts_outside_window_or_days(self):
        self.refused(rows=self.rows + [HeardRow("367099999", WIN[1], "row-late", LAT, LON)], msg="window")
        self.refused(days=ALL_DAYS - {cg._day(T0)}, msg="available day")

    def test_bad_provisional(self):
        i = next(i for i, a in enumerate(self.alerts) if a.status == "provisional")
        alerts = list(self.alerts)
        alerts[i] = dataclasses.replace(alerts[i], alert_id="d" * 64)
        self.refused(alerts, msg="provisional")


class TestMetrics(unittest.TestCase):
    def expected(self, rows, days=ALL_DAYS):
        events = detect(rows, days)
        finals = [e for e in events if e["status"] == "final"]
        by = {s: sum(e["coverage_status"] == s for e in finals) for s in cg.COVERAGE_STATES}
        return finals, by, sum(e["status"] == "censored" for e in events)

    def test_counts_match_detect_and_balance(self):
        for rows in (heard(scenario()), heard(scenario(now=1)), heard(with_quiet(scenario(now=4, base=4)))):
            finals, by, censored = self.expected(rows)
            m = adapt(rows)["metrics"]
            self.assertEqual(m, {"closed_gaps": len(finals), "finalized": len(finals), "held": 0,
                                 "refused": 0, "censored": censored, "by_coverage": by})
            self.assertEqual(sum(m["by_coverage"].values()), m["finalized"])

    def test_every_coverage_state_is_reported_even_when_zero(self):
        m = adapt(heard(scenario()))["metrics"]
        self.assertEqual(set(m["by_coverage"]), set(cg.COVERAGE_STATES))
        self.assertEqual(m["by_coverage"]["coverage_drop"], 0)

    def test_lateness_holds_are_counted(self):
        rows = heard(scenario())
        got = adapt(rows, lateness=3 * 3600)
        m = got["metrics"]
        finals, _, _ = self.expected(rows)
        self.assertGreater(m["held"], 0)
        self.assertEqual((m["closed_gaps"], m["finalized"] + m["held"], m["held"]),
                         (len(finals), len(finals), len(got["held"])))
        self.assertEqual(sum(m["by_coverage"].values()), m["finalized"])

    def test_missing_day_finals_count_as_unknown(self):
        missing = cg._day(T0 - WEEK)
        rows = [r for r in heard(scenario()) if cg._day(r.t) != missing]
        m = adapt(rows, days=ALL_DAYS - {missing})["metrics"]
        _, by, _ = self.expected(rows, ALL_DAYS - {missing})
        self.assertEqual(m["by_coverage"], by)
        self.assertGreater(by["unknown"], 0)

    def test_metrics_hold_no_vessel_identifiers(self):
        text = json.dumps(adapt(heard(scenario()))["metrics"])
        self.assertIsNone(re.search(r"[0-9]{9}", text))


class TestSeparation(unittest.TestCase):
    def test_replay_package_never_reaches_the_seam(self):
        for path in (ROOT / "src/ghost_ships/replay").glob("*.py"):
            self.assertNotIn("gs06_replay_seam", path.read_text(), path.name)

    def test_replay_alerts_stay_pending(self):
        for a in replay(heard(scenario())):
            self.assertEqual((a.coverage_status, a.canonical_event_id), (drv.PENDING_GS06, None))


if __name__ == "__main__":
    unittest.main()
