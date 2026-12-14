"""GS-06 review units for GS-10 (agreed on #11): eligibility, grouping, strata, U1 frame, slices.

Synthetic gap records only. They go through ``validation.development.inventory`` first, so the
units carry exactly the ``gs06:`` refs GS-10 computes. Twin of ``test_close_pairs_review``.
"""
import hashlib
import json
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.detectors import coverage_gaps_review as rv  # noqa: E402
from ghost_ships.detectors.q1_pilot import load_thresholds  # noqa: E402
from ghost_ships.validation import development  # noqa: E402

SNAP = "b" * 64
CFG_HASH = "00172a02a29e41bf"
A, B, C, D, E = "367000001", "367000002", "367000003", "367000004", "367000005"
CORE = {"south": 40.0, "north": 41.0, "west": -74.5, "east": -73.0}
IN, OUT = (40.5, -74.0), (42.0, -74.0)
DEV = {"development": {"start": "2024-02-01T00:00:00Z", "end": "2024-03-01T00:00:00Z", "region": "test"}}


def in_core(lat, lon):
    return CORE["south"] <= lat <= CORE["north"] and CORE["west"] <= lon <= CORE["east"]


def t(day, h):
    return f"2024-02-{day:02d}T{int(h):02d}:{int(round((h % 1) * 60)):02d}:00Z"


def gap(v, day, start_h, end_h, cov="supported", sep_km=0.02, ends=(IN, IN), status="final", geom=True):
    ident = hashlib.sha256(f"{v}{day}{start_h}{status}".encode()).hexdigest()[:32]
    final = status == "final"
    coords = [[ends[0][1], ends[0][0]], [ends[1][1], ends[1][0]]]
    return {"participants": [v], "status": status, "coverage_status": cov if final else "unknown",
            "event_id": ident if final else None, "alert_id": None if final else ident,
            "source_snapshot": SNAP, "config_hash": CFG_HASH,
            "window_start": t(day, start_h), "window_end": t(day, end_h) if final else None,
            "geometry": {"type": "MultiPoint", "coordinates": coords} if (final and geom) else None,
            "evidence": {"duration_minutes": (end_h - start_h) * 60, "endpoint_separation_km": sep_km,
                         "reasons": [] if cov != "unknown" else ["sparse_peers"]}}


def rows():
    return [
        # A: supported 02:00-04:00, then unknown 30 min later (joins: mixed), then supported 6 h later.
        gap(A, 3, 2, 4), gap(A, 3, 4.5, 6, "unknown"), gap(A, 3, 12, 14),
        # B: moving supported 13 h gap -> flagged all_supported|moving|dur_12-24h.
        gap(B, 4, 1, 14, sep_km=3.0),
        # C: coverage_drop only, two gaps joined at exactly 60 min -> one U1 unit.
        gap(C, 5, 1, 3, "coverage_drop"), gap(C, 5, 4, 6, "coverage_drop"),
        # D: unknown only -> abstention; coverage_drop + unknown -> contains_abstention.
        gap(D, 6, 1, 3, "unknown"), gap(D, 7, 1, 3, "coverage_drop"), gap(D, 7, 3.5, 5, "unknown"),
        # E: ineligible events: censored, no position, endpoint outside the core box.
        gap(E, 8, 1, 3, status="censored"), gap(E, 9, 1, 3, geom=False), gap(E, 10, 1, 3, ends=(IN, OUT)),
    ]


def inventory(rs=None):
    blob = "".join(json.dumps(r, sort_keys=True) + "\n" for r in (rs or rows())).encode()
    return development.inventory(blob, detector="gs06", source_snapshot=SNAP, config_hash=CFG_HASH,
                                 expected_sha256=hashlib.sha256(blob).hexdigest(), max_records=1000)


def frame(rs=None, slices=DEV, **kw):
    args = dict(gap_minutes=60, stationary_max_km=0.1, slices=slices, in_core=in_core)
    args.update(kw)
    return rv.build_frame(inventory(rs), **args)


def strata(f):
    return {u["vessels"][0] + "@" + u["id"][-6:]: u["stratum"] for u in f["units"]}


class TestEligibilityAndGrouping(unittest.TestCase):
    def test_ineligible_events_are_counted_not_grouped(self):
        f = frame()
        self.assertEqual(f["excluded_events"],
                         {"censored": 1, "no_endpoint_position": 1, "endpoint_outside_core": 1})
        self.assertEqual(f["counts"]["events"], 12)
        self.assertEqual(f["counts"]["eligible_gaps"], 9)
        self.assertNotIn(E, {u["vessels"][0] for u in f["units"]})

    def test_one_vessels_gaps_join_within_the_gap_and_split_beyond_it(self):
        f = frame()
        a_units = [u for u in f["units"] if u["vessels"] == [A]]
        self.assertEqual(len(a_units), 2)
        self.assertEqual(sorted(len(f["members"][u["id"]]) for u in a_units), [1, 2])

    def test_exactly_the_gap_threshold_joins(self):
        f = frame()
        c = [u for u in f["units"] if u["vessels"] == [C]]
        self.assertEqual(len(c), 1)
        self.assertEqual(len(f["members"][c[0]["id"]]), 2)
        f = frame(gap_minutes=59)
        self.assertEqual(len([u for u in f["units"] if u["vessels"] == [C]]), 2)

    def test_different_vessels_never_join(self):
        rs = [gap(A, 3, 2, 4), gap(B, 3, 4.1, 6)]
        self.assertEqual(frame(rs)["counts"]["units"], 2)

    def test_censored_member_does_not_bridge_two_gaps(self):
        rs = [gap(A, 3, 1, 2), gap(A, 3, 2.5, 3, status="censored"), gap(A, 3, 4, 5)]
        self.assertEqual(frame(rs)["counts"]["units"], 2)

    def test_group_and_id_are_the_earliest_members_gs10_ref(self):
        inv = inventory()
        refs = {u["evidence"]["window_start"] + u["evidence"]["participants"][0]: u["review_ref"]
                for u in inv["units"]}
        f = rv.build_frame(inv, gap_minutes=60, stationary_max_km=0.1, slices=DEV, in_core=in_core)
        mixed = next(u for u in f["units"] if u["stratum"].startswith("flagged:mixed"))
        self.assertEqual(mixed["id"], refs[t(3, 2) + A])
        self.assertEqual(mixed["id"], mixed["group"])
        self.assertTrue(mixed["id"].startswith("gs06:"))


class TestStrata(unittest.TestCase):
    def test_strata(self):
        got = sorted(u["stratum"] for u in frame()["units"])
        self.assertEqual(got, sorted([
            "flagged:mixed|stationary|dur_1-3h",
            "flagged:all_supported|stationary|dur_1-3h",
            "flagged:all_supported|moving|dur_12-24h",
            "unflagged:coverage_drop"]))

    def test_excluded_units(self):
        self.assertEqual(frame()["excluded"], {"abstention_only": 1, "contains_abstention": 1})

    def test_stationary_needs_every_supported_member_within_the_limit(self):
        rs = [gap(A, 3, 1, 2, sep_km=0.05), gap(A, 3, 2.5, 4, sep_km=0.5)]
        self.assertIn("|moving|", frame(rs)["units"][0]["stratum"])
        self.assertIn("|stationary|", frame(rs, stationary_max_km=1.0)["units"][0]["stratum"])

    def test_duration_band_is_the_longest_supported_member(self):
        rs = [gap(A, 3, 1, 2), gap(A, 3, 2.5, 7)]
        self.assertTrue(frame(rs)["units"][0]["stratum"].endswith("dur_3-12h"))
        rs = [gap(A, 3, 1, 2), gap(A, 3, 2.5, 20, "unknown")]  # the unknown member doesn't set the band
        self.assertTrue(frame(rs)["units"][0]["stratum"].endswith("dur_1-3h"))

    def test_frame_units_have_exactly_the_manifest_fields(self):
        for u in frame()["units"]:
            self.assertEqual(set(u), {"id", "group", "vessels", "slice", "stratum"})


class TestSlices(unittest.TestCase):
    def test_unit_outside_every_slice_is_excluded_before_strata(self):
        narrow = {"dev": {"start": "2024-02-05T00:00:00Z", "end": "2024-02-08T00:00:00Z", "region": "t"}}
        f = frame(slices=narrow)
        self.assertEqual(f["excluded"]["outside_slices"], 3)  # A (two units) and B start before Feb 5
        self.assertEqual({u["vessels"][0] for u in f["units"]}, {C})
        self.assertEqual(f["counts"]["gaps_by_slice"], {"dev": 5})

    def test_straddling_unit_is_excluded(self):
        rs = [gap(A, 29, 22, 23), gap(A, 29, 23.5, 23.9)]
        early = {"dev": {"start": "2024-02-01T00:00:00Z", "end": "2024-02-29T23:30:00Z", "region": "t"}}
        self.assertEqual(frame(rs, slices=early)["excluded"], {"straddles_slice": 1})

    def test_accounting_balances(self):
        f = frame()
        self.assertEqual(f["counts"]["eligible_gaps"] + sum(f["excluded_events"].values()), f["counts"]["events"])
        self.assertEqual(sum(len(m) for m in f["members"].values()) + f["counts"]["excluded_unit_gaps"],
                         f["counts"]["eligible_gaps"])


class TestFailsClosed(unittest.TestCase):
    def test_config_keys_are_required(self):
        with self.assertRaises(ValueError):
            rv.params_from_config({"validation": {"review_unit_gap_minutes": 60}})
        with self.assertRaises(ValueError):
            rv.params_from_config({})
        cfg = load_thresholds(ROOT / "configs/config.yaml")
        if "validation" in cfg:  # PyYAML present: the shared config carries both keys
            self.assertEqual(rv.params_from_config(cfg), {"gap_minutes": 60, "stationary_max_km": 0.1})

    def test_bad_parameters(self):
        for kw in ({"gap_minutes": 0}, {"gap_minutes": 1.5}, {"stationary_max_km": -1},
                   {"stationary_max_km": float("nan")}):
            with self.assertRaises(ValueError, msg=kw):
                frame(**kw)

    def test_gs07_inventory_is_refused(self):
        inv = dict(inventory(), detector="gs07")
        with self.assertRaises(ValueError):
            rv.build_frame(inv, gap_minutes=60, stationary_max_km=0.1, slices=DEV, in_core=in_core)


class TestSummaryAndCommittedRecord(unittest.TestCase):
    def test_summary_is_identifier_free(self):
        s = rv.summary(frame())
        text = json.dumps(s)
        for v in (A, B, C, D, E):
            self.assertNotIn(v, text)
        self.assertNotIn("gs06:", text)
        self.assertEqual(s["flagged"] + s["unflagged"], s["frame_units"])

    def test_committed_february_summary_is_consistent(self):
        s = json.loads((ROOT / "docs/gs06_review_frame_2024-02.json").read_text())
        record = json.loads((ROOT / "docs/q1_month_run.json").read_text())
        self.assertEqual((s["receipt_sha256"], s["source_snapshot"], s["config_hash"]),
                         (record["events_sha256"], record["source_snapshot"], record["config_hash"]))
        self.assertEqual(s["counts"]["events"], record["events_total"])
        c = s["counts"]
        self.assertEqual(c["eligible_gaps"] + sum(s["excluded_events"].values()), c["events"])
        self.assertEqual(s["member_gaps"] + c["excluded_unit_gaps"], c["eligible_gaps"])
        self.assertEqual(sum(s["by_slice_and_stratum"].values()), s["frame_units"])
        self.assertEqual(s["excluded_events"]["censored"], record["events_by_status_coverage"]["censored/unknown"])
        self.assertNotRegex(json.dumps(s), r'"[0-9]{9}"')


M = 1 / 60  # one minute in hours


def sub_rows():
    """A 30-minute GS-06 run: silences of 30 min or more (U2, declared on #11)."""
    return [
        # A: 40 min, stationary, alone -> unflagged:subthreshold|stationary|dur_30-45m.
        gap(A, 3, 2, 2 + 40 * M, "unknown"),
        # B: 50 min moving, then 30 min stationary 45 min later -> one unit (moving, 45-60m).
        gap(B, 4, 1, 1 + 50 * M, sep_km=3.0), gap(B, 4, 2 + 35 * M, 3 + 5 * M, "coverage_drop"),
        # C: 40 min, then a 2 h gap 20 min later -> excluded touches_60min_gap;
        #    a 30 min silence 3 h after the long gap ends -> its own unit.
        gap(C, 5, 1, 1 + 40 * M), gap(C, 5, 2, 4), gap(C, 5, 7, 7 + 30 * M),
        # D: 40 min then a censored silence starting 30 min later -> touches_60min_gap.
        gap(D, 6, 0, 40 * M), gap(D, 6, 1 + 10 * M, 9, status="censored"),
        # E: exactly 60 min is not sub-threshold; ineligible sub-threshold silences are counted.
        gap(E, 8, 1, 2), gap(E, 9, 1, 1 + 40 * M, geom=False), gap(E, 10, 1, 1 + 40 * M, ends=(IN, OUT)),
    ]


def sub_frame(rs=None, slices=DEV, **kw):
    args = dict(gap_minutes=60, stationary_max_km=0.1, slices=slices, in_core=in_core)
    args.update(kw)
    return rv.build_subthreshold_frame(inventory(rs or sub_rows()), **args)


class TestSubthresholdU2(unittest.TestCase):
    """U2 strata as declared on #11 before any counting (PO item 7)."""

    def test_strata_follow_the_declaration(self):
        f = sub_frame()
        by_vessel = {u["vessels"][0]: [] for u in f["units"]}
        for u in f["units"]:
            by_vessel[u["vessels"][0]].append(u["stratum"])
        self.assertEqual(by_vessel[A], ["unflagged:subthreshold|stationary|dur_30-45m"])
        self.assertEqual(by_vessel[B], ["unflagged:subthreshold|moving|dur_45-60m"])
        self.assertEqual(by_vessel[C], ["unflagged:subthreshold|stationary|dur_30-45m"])
        self.assertEqual(set(by_vessel), {A, B, C})
        self.assertEqual({u["stratum"].split("|")[0] for u in f["units"]}, {"unflagged:subthreshold"})

    def test_silences_join_by_the_review_unit_rule_and_coverage_does_not_matter(self):
        f = sub_frame()
        b = [u for u in f["units"] if u["vessels"] == [B]]
        self.assertEqual(len(b), 1)
        self.assertEqual(len(f["members"][b[0]["id"]]), 2)

    def test_units_touching_a_60_minute_or_censored_silence_are_excluded_and_counted(self):
        f = sub_frame()
        self.assertEqual(f["excluded"], {"touches_60min_gap": 2})
        self.assertEqual(f["counts"]["excluded_unit_silences"], 2)
        self.assertEqual(f["counts"]["silences_60_min_or_more"], 2)  # C's 2 h and E's exactly 60 min

    def test_ineligible_silences_are_counted_never_reviewed(self):
        f = sub_frame()
        self.assertEqual(f["excluded_events"],
                         {"censored": 1, "no_endpoint_position": 1, "endpoint_outside_core": 1})
        self.assertEqual(f["counts"]["events"], 11)
        self.assertEqual(f["counts"]["eligible_subthreshold"], 6)

    def test_units_are_manifest_shaped_and_members_are_inventory_refs(self):
        f = sub_frame()
        refs = {u["review_ref"] for u in inventory(sub_rows())["units"]}
        for u in f["units"]:
            self.assertEqual(set(u), {"id", "group", "vessels", "slice", "stratum"})
            self.assertEqual(u["id"], f["members"][u["id"]][0])
            self.assertTrue(set(f["members"][u["id"]]) <= refs)
        self.assertEqual(f["frame"], "subthreshold")
        self.assertEqual(f["rules"]["subthreshold_minutes"], [30, 60])

    def test_slices_come_first(self):
        narrow = {"development": {"start": "2024-02-04T00:00:00Z", "end": "2024-02-05T00:00:00Z",
                                  "region": "test"}}
        f = sub_frame(slices=narrow)
        self.assertEqual({u["vessels"][0] for u in f["units"]}, {B})
        self.assertEqual(f["excluded"]["outside_slices"], 4)  # A, both of C's, D: slices come first

    def test_a_silence_under_30_minutes_means_this_is_not_a_30_minute_run(self):
        with self.assertRaisesRegex(ValueError, "not a 30-minute run"):
            sub_frame(sub_rows() + [gap(A, 11, 1, 1 + 20 * M)])

    def test_bad_rules_refused(self):
        for kw in ({"gap_minutes": 0}, {"gap_minutes": 60.0}, {"stationary_max_km": -1},
                   {"stationary_max_km": float("nan")}):
            with self.subTest(**kw), self.assertRaises(ValueError):
                sub_frame(**kw)

    def test_summary_is_identifier_free(self):
        s = json.dumps(rv.summary(sub_frame()))
        for v in (A, B, C, D, E):
            self.assertNotIn(v, s)
        self.assertNotIn("gs06:", s)
        self.assertIn('"frame": "subthreshold"', s)

    def test_the_shared_60_minute_default_is_unchanged(self):
        cfg = load_thresholds(ROOT / "configs/config.yaml")
        self.assertEqual(cfg["dark_gap_min_minutes"], 60)
        sys.path.insert(0, str(ROOT / "scripts"))
        import gs06_review_frame as cli
        from ghost_ships.detectors import coverage_gaps as cg
        self.assertEqual(cg.config_hash(cg._params(cfg)), CFG_HASH)
        self.assertNotEqual(cli.subthreshold_config_hash(cfg), CFG_HASH)
        self.assertEqual(load_thresholds(ROOT / "configs/config.yaml")["dark_gap_min_minutes"], 60)

    def test_cli_refuses_a_record_that_is_not_the_30_minute_run(self):
        import tempfile
        sys.path.insert(0, str(ROOT / "scripts"))
        import gs06_review_frame as cli
        blob = "".join(json.dumps(r, sort_keys=True) + "\n" for r in sub_rows())
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            (d / "events.jsonl").write_text(blob)
            (d / "slices.json").write_text(json.dumps(DEV))
            region = {"name": "test", "south": 40.0, "north": 41.0, "west": -74.5, "east": -73.0, "margin_km": 0}
            record = {"source_snapshot": SNAP, "config_hash": CFG_HASH, "events_total": 11, "region": region,
                      "events_sha256": hashlib.sha256(blob.encode()).hexdigest()}
            (d / "rec.json").write_text(json.dumps(record))
            args = ["--events", str(d / "events.jsonl"), "--record", str(d / "rec.json"),
                    "--slices", str(d / "slices.json"), "--subthreshold"]
            self.assertEqual(cli.main(args + ["--out", str(d / "f1.json")]), 1)  # 60-min run's hash
            self.assertFalse((d / "f1.json").exists())


if __name__ == "__main__":
    unittest.main()
