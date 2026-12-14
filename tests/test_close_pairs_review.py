"""GS-07 review units for GS-10 (agreed on #11): grouping, strata, N1 frame, slices. Pure Python.

Synthetic segment records only. They go through ``validation.development.inventory`` first, so
the units carry exactly the ``gs07-artifact:`` refs GS-10 computes.
"""
import copy
import hashlib
import json
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.detectors import close_pairs_review as rv  # noqa: E402
from ghost_ships.validation import development, manifest, protocol  # noqa: E402

SNAP = "a" * 64
CFG_HASH = "466568343ac0add1"
H = 3600


def seg(a, b, start_h, end_h, status="below_min_span", evidence="confident", reasons=(), n=3):
    t = lambda h: f"2024-01-02T{int(h):02d}:{int(round((h % 1) * 60)):02d}:00Z"
    return {"participants": [a, b], "status": status, "evidence": evidence,
            "unknown_reasons": list(reasons), "window_start": t(start_h), "window_end": t(end_h),
            "supported_start": t(start_h), "supported_end": t(end_h),
            "supported_hours": round(end_h - start_h, 4), "n_contacts": n, "min_dist_m": 100.0,
            "max_dist_m": 200.0, "max_gap_s": 60, "port_context": "unknown",
            "contact_rows": [[f"{a}-{start_h}-{i}", f"{b}-{start_h}-{i}"] for i in range(n)]}


A, B, C, D, E, F, G = ("367000001", "367000002", "367000003", "367000004", "367000005",
                       "367000006", "367000007")


def rows():
    return [
        # Pair A-B: candidate, then a short fragment 30 min later (joins: mixed), then one 3 h later.
        seg(A, B, 1.0, 4.0, "candidate"), seg(A, B, 4.5, 5.0), seg(A, B, 8.0, 8.5),
        # Pair A-C: candidate only (A has two candidate partners: degree 2).
        seg(A, C, 10.0, 13.0, "candidate"),
        # Pair D-E: fragments only, each short, joined extent 2.5 h -> N1.
        seg(D, E, 1.0, 1.5), seg(D, E, 2.0, 2.75), seg(D, E, 3.0, 3.5),
        # Pair D-F: one short fragment -> short proximity, excluded.
        seg(D, F, 6.0, 6.5),
        # Pair E-F: unknown evidence only -> abstention, excluded.
        seg(E, F, 9.0, 10.0, "unknown", "unknown", ("missing_sog",)),
        # Pair F-G: fragment then unknown 20 min later -> contains an abstention, excluded.
        seg(F, G, 12.0, 13.0), seg(F, G, 13.25, 14.0, "unknown", "unknown", ("missing_sog",)),
        # Pair B-G: open at day end (candidate span) -> flagged, censored member kept.
        seg(B, G, 20.0, 23.99, "open"), ]


def inventory(rs=None):
    blob = "".join(json.dumps(r, sort_keys=True) + "\n" for r in (rs or rows())).encode()
    return development.inventory(blob, detector="gs07", source_snapshot=SNAP, config_hash=CFG_HASH,
                                 expected_sha256=hashlib.sha256(blob).hexdigest(), max_records=1000)


DAY = {"calibration": {"start": "2024-01-02T00:00:00Z", "end": "2024-01-03T00:00:00Z",
                       "region": "ny_bight@v1"},
       "holdout": {"start": "2024-02-01T00:00:00Z", "end": "2024-02-02T00:00:00Z",
                   "region": "ny_bight@v1"}}


def build(inv=None, slices=DAY, gap=60, min_hours=2.0):
    return rv.build_frame(inv or inventory(), gap_minutes=gap, min_span_hours=min_hours, slices=slices)


class TestGrouping(unittest.TestCase):
    def test_pairs_join_within_the_gap_and_never_across_pairs(self):
        inv = inventory()
        units = rv.group_units(inv, gap_s=60 * 60)
        by_pair = {}
        for u in units:
            by_pair.setdefault(tuple(u["vessels"]), []).append(len(u["members"]))
        self.assertEqual(by_pair[(A, B)], [2, 1])      # 30 min joins; 3 h does not
        self.assertEqual(by_pair[(D, E)], [3])
        self.assertEqual(by_pair[(F, G)], [2])
        self.assertEqual(sum(len(u["members"]) for u in units), inv["count"])
        refs = [r for u in units for r in u["members"]]
        self.assertEqual(sorted(refs), sorted(x["review_ref"] for x in inv["units"]))

    def test_gap_boundary_is_inclusive_and_order_does_not_matter(self):
        rs = [seg(A, B, 1.0, 2.0), seg(A, B, 3.0, 4.0)]  # exactly 60 min apart
        self.assertEqual(len(rv.group_units(inventory(rs), gap_s=3600)), 1)
        self.assertEqual(len(rv.group_units(inventory(rs), gap_s=3599)), 2)
        shuffled = inventory(list(reversed(rows())))
        key = lambda units: sorted((u["group"], tuple(u["members"])) for u in units)
        self.assertEqual(key(rv.group_units(shuffled, gap_s=3600)),
                         key(rv.group_units(inventory(), gap_s=3600)))

    def test_a_pair_listed_in_either_order_is_one_pair(self):
        rs = [seg(A, B, 1.0, 2.0), seg(B, A, 2.5, 3.0)]
        (u,) = rv.group_units(inventory(rs), gap_s=3600)
        self.assertEqual((u["vessels"], len(u["members"])), ([A, B], 2))

    def test_group_is_the_earliest_members_inventory_ref(self):
        inv = inventory()
        ref_of = {json.dumps(x["evidence"], sort_keys=True): x["review_ref"] for x in inv["units"]}
        (ab,) = [u for u in rv.group_units(inv, gap_s=3600)
                 if tuple(u["vessels"]) == (A, B) and len(u["members"]) == 2]
        self.assertEqual(ab["group"], ref_of[json.dumps(seg(A, B, 1.0, 4.0, "candidate"), sort_keys=True)])
        self.assertTrue(all(r.startswith("gs07-artifact:") for r in ab["members"]))


class TestFrame(unittest.TestCase):
    def setUp(self):
        self.f = build()
        self.by_vessels = {}
        for u in self.f["units"]:
            self.by_vessels.setdefault(tuple(u["vessels"]), []).append(u)

    def test_units_have_exactly_the_manifest_fields(self):
        for u in self.f["units"]:
            self.assertEqual(set(u), {"id", "group", "vessels", "slice", "stratum"})
            self.assertEqual(u["id"], u["group"])

    def test_flagged_strata_split_all_candidate_mixed_span_and_cluster_degree(self):
        strata = sorted(u["stratum"] for u in self.f["units"] if u["stratum"].startswith("flagged:"))
        self.assertEqual(strata, [
            "flagged:all_candidate|span_2-4h|degree_2-3",   # A-C: longest candidate 3 h, A has 2 partners
            "flagged:mixed|span_2-4h|degree_2-3",           # A-B with its 30-min fragment
        ])

    def test_cluster_degree_counts_candidate_partners_only(self):
        # A also has unknown, open and short segments with D, E and F: none are candidate partners.
        extra = [seg(A, D, 15.0, 16.0, "unknown", "unknown", ("missing_sog",)),
                 seg(A, E, 17.0, 23.99, "open"), seg(A, F, 18.0, 18.5)]
        f = build(inventory(rows() + extra))
        (ac,) = [u for u in f["units"] if u["vessels"] == [A, C]]
        self.assertTrue(ac["stratum"].endswith("|degree_2-3"), ac["stratum"])

    def test_n1_is_fragments_whose_grouped_extent_reaches_the_minimum_span(self):
        (de,) = self.by_vessels[(D, E)]
        self.assertEqual(de["stratum"], "unflagged:n1_fragmented")
        self.assertNotIn((D, F), self.by_vessels)
        self.assertEqual(self.f["excluded"]["short_proximity"], 2)  # D-F, and A-B's lone 8:00 fragment

    def test_abstentions_and_censored_are_excluded_and_counted_never_negatives(self):
        ex = self.f["excluded"]
        self.assertEqual(ex["abstention_only"], 1)       # E-F unknown
        self.assertEqual(ex["contains_abstention"], 1)   # F-G fragment + unknown
        self.assertEqual(ex["censored_open"], 1)         # B-G open at day end
        self.assertNotIn((E, F), self.by_vessels)
        self.assertNotIn((B, G), self.by_vessels)

    def test_every_segment_is_accounted_for_once(self):
        c = self.f["counts"]
        self.assertEqual(c["segments"], len(rows()))
        self.assertEqual(c["units"], len(self.f["units"]) + sum(self.f["excluded"].values()))
        self.assertEqual(sum(len(m) for m in self.f["members"].values()) + c["excluded_segments"],
                         len(rows()))
        self.assertEqual(set(self.f["members"]), {u["group"] for u in self.f["units"]})

    def test_summary_is_identifier_free(self):
        blob = json.dumps(rv.summary(self.f))
        for m in (A, B, C, D, E, F, G):
            self.assertNotIn(m, blob)
        self.assertNotIn("gs07-artifact:", blob)


class TestSlices(unittest.TestCase):
    def test_unit_takes_the_slice_of_its_first_start_and_straddlers_are_excluded(self):
        slices = {"calibration": {"start": "2024-01-02T00:00:00Z", "end": "2024-01-02T12:00:00Z",
                                  "region": "r@v1"},
                  "holdout": {"start": "2024-01-02T12:00:00Z", "end": "2024-01-03T00:00:00Z",
                              "region": "r@v1"}}
        f = build(slices=slices)
        got = {tuple(u["vessels"]): u["slice"] for u in f["units"]}
        self.assertEqual(got[(A, B)], "calibration")
        self.assertEqual(got[(D, E)], "calibration")
        self.assertNotIn((A, C), got)                    # 10:00-13:00 crosses 12:00
        self.assertEqual(f["excluded"]["straddles_slice"], 1)

    def test_units_outside_both_windows_are_excluded(self):
        slices = copy.deepcopy(DAY)
        slices["calibration"]["start"] = "2024-01-02T05:00:00Z"
        f = build(slices=slices)
        self.assertGreater(f["excluded"]["outside_slices"], 0)
        self.assertNotIn((D, E), {tuple(u["vessels"]) for u in f["units"]})


class TestGs10Handoff(unittest.TestCase):
    def request(self, units, unseen=False):
        strata = sorted({u["stratum"] for u in units if u["slice"] == "holdout"})
        def alloc(kind, total=50):
            names = [s for s in strata if s.startswith(kind + ":")] or [f"{kind}:none"]
            out = {n: total // len(names) for n in names}
            out[names[0]] += total - sum(out.values())
            return out
        return {"protocol": {"id": "t", "detector_version": "f52bdd9", "source_snapshot": SNAP,
                             "rubric": "r", "reason_codes": ["x"], "reviewers": ["r1", "r2"],
                             "confidence": 0.95, "unseen_vessels": unseen, "slices": SPLIT},
                "units": units, "allocations": {**alloc("flagged"), **alloc("unflagged")}}

    def config(self):
        import yaml
        return yaml.safe_load((ROOT / "configs/config.yaml").read_text())

    def test_units_feed_manifest_prepare_and_protocol_split(self):
        f = build(slices=SPLIT)
        self.assertEqual({u["slice"] for u in f["units"]}, {"calibration", "holdout"})
        rec = manifest.prepare(self.request(f["units"]), self.config())
        self.assertEqual(rec["frame_hash"], protocol.fingerprint(sorted(f["units"], key=lambda u: u["id"])))
        self.assertEqual(rec["status"], "ready_for_owner_review")  # PO thresholds set in config.yaml

    def test_vessel_reuse_across_slices_is_caught_downstream_when_unseen_vessels(self):
        f = build(slices=SPLIT)
        with self.assertRaisesRegex(ValueError, "Leakage"):
            manifest.prepare(self.request(f["units"], unseen=True), self.config())


SPLIT = {"calibration": {"start": "2024-01-02T00:00:00Z", "end": "2024-01-02T07:00:00Z",
                         "region": "r@v1"},
         "holdout": {"start": "2024-01-02T07:00:00Z", "end": "2024-01-03T00:00:00Z", "region": "r@v1"}}


class TestConfig(unittest.TestCase):
    def test_gap_comes_from_the_shared_config_key_with_no_silent_default(self):
        import yaml
        cfg = yaml.safe_load((ROOT / "configs/config.yaml").read_text())
        self.assertEqual(cfg["validation"]["review_unit_gap_minutes"], 60)
        self.assertEqual(rv.params_from_config(cfg), {"gap_minutes": 60, "min_span_hours": 2.0})
        cfg["validation"]["review_unit_gap_minutes"] = 0
        with self.assertRaises(ValueError):  # passed through, then refused: never replaced by 60
            rv.build_frame(inventory(), slices=DAY, **rv.params_from_config(cfg))
        del cfg["validation"]["review_unit_gap_minutes"]
        with self.assertRaisesRegex(ValueError, "review_unit_gap_minutes"):
            rv.params_from_config(cfg)
        row = next(l for l in (ROOT / "docs/thresholds.md").read_text().splitlines()
                   if l.startswith("| `review_unit_gap_minutes` |"))
        self.assertIn("#11", row)

    def test_bad_parameters_fail_closed(self):
        for kw in ({"gap": 0}, {"gap": -5}, {"min_hours": 0}, {"gap": 60.5}):
            with self.subTest(kw), self.assertRaises(ValueError):
                build(**kw)
        inv = inventory()
        inv["detector"] = "gs06"
        with self.assertRaisesRegex(ValueError, "gs07"):
            build(inv)


class TestCli(unittest.TestCase):
    SCRIPT = ROOT / "scripts/gs07_review_frame.py"

    def world(self, d):
        blob = "".join(json.dumps(r, sort_keys=True) + "\n" for r in rows())
        seg_path, receipt, slices = Path(d) / "events.jsonl", Path(d) / "r.json", Path(d) / "s.json"
        seg_path.write_text(blob)
        receipt.write_text(json.dumps({"selection": {"source_snapshot": SNAP}, "config_hash": CFG_HASH,
                                       "events": {"count": len(rows()),
                                                  "sha256": hashlib.sha256(blob.encode()).hexdigest()}}))
        slices.write_text(json.dumps({"development": DAY["calibration"]}))
        return seg_path, receipt, slices

    def run_cli(self, *args):
        import subprocess
        return subprocess.run([sys.executable, str(self.SCRIPT), *args], capture_output=True, text=True, cwd=ROOT)

    def test_writes_private_frame_and_identifier_free_summary_once(self):
        import tempfile
        with tempfile.TemporaryDirectory() as d:
            seg_path, receipt, slices = self.world(d)
            out, summ = Path(d) / "frame.json", Path(d) / "summary.json"
            args = ["--segments", str(seg_path), "--receipt", str(receipt), "--slices", str(slices),
                    "--out", str(out), "--summary-out", str(summ)]
            r = self.run_cli(*args)
            self.assertEqual(r.returncode, 0, r.stderr)
            self.assertEqual(out.stat().st_mode & 0o777, 0o600)
            s = json.loads(summ.read_text())
            self.assertEqual((s["flagged"], s["unflagged"]), (2, 1))
            self.assertEqual(s["counts"]["segments"], len(rows()))
            self.assertNotIn(A, summ.read_text())
            self.assertIn(A, out.read_text())
            self.assertNotEqual(self.run_cli(*args).returncode, 0)  # write-once

    def test_refuses_a_segment_file_that_is_not_the_reviewed_one(self):
        import tempfile
        with tempfile.TemporaryDirectory() as d:
            seg_path, receipt, slices = self.world(d)
            seg_path.write_text(seg_path.read_text() + "\n")
            out = Path(d) / "frame.json"
            r = self.run_cli("--segments", str(seg_path), "--receipt", str(receipt),
                             "--slices", str(slices), "--out", str(out))
            self.assertEqual(r.returncode, 1)
            self.assertIn("not written", r.stderr)
            self.assertFalse(out.exists())


class TestCommittedDevelopmentFrame(unittest.TestCase):
    """The frame built from the reviewed 2024-01-02 segments (identifier-free summary only)."""
    SUMMARY = ROOT / "docs/gs07_review_frame_2024-01-02.json"

    def setUp(self):
        self.s = json.loads(self.SUMMARY.read_text())
        self.r = json.loads((ROOT / "docs/gs07_silver_day_parity_yarn_run.json").read_text())

    def test_bound_to_the_reviewed_gs07_run_and_the_agreed_rules(self):
        s, r = self.s, self.r
        self.assertEqual(s["receipt_sha256"], r["events"]["sha256"])
        self.assertEqual((s["source_snapshot"], s["config_hash"]),
                         (r["selection"]["source_snapshot"], r["config_hash"]))
        self.assertEqual(s["counts"]["segments"], r["events"]["count"])
        self.assertEqual(s["rules"], {"review_unit_gap_minutes": 60, "min_span_hours": 2.0})

    def test_counts_reconcile(self):
        s = self.s
        self.assertEqual(sum(s["by_slice_and_stratum"].values()), s["frame_units"])
        self.assertEqual(s["flagged"] + s["unflagged"], s["frame_units"])
        self.assertEqual(s["frame_units"] + sum(s["excluded"].values()), s["counts"]["units"])
        self.assertEqual(s["member_segments"] + s["counts"]["excluded_segments"], s["counts"]["segments"])
        self.assertEqual((s["counts"]["units"], s["flagged"], s["unflagged"]), (4556, 410, 385))

    def test_identifier_free(self):
        import re
        text = self.SUMMARY.read_text()
        self.assertIsNone(re.search(r"\b\d{9}\b", text))
        self.assertNotIn("gs07-artifact:", text)


if __name__ == "__main__":
    unittest.main()
