"""GS-17 U2 review workspace: calibration draw, holdout gate, blinded bundle, vote merge, page.

Design and PO decisions on #11 (2026-12-14). Synthetic data only; no holdout is ever opened.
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

from ghost_ships.ui import close_pair_display as disp  # noqa: E402
from ghost_ships.ui import review_u2 as u2  # noqa: E402
from ghost_ships.detectors import close_pairs_day as cpd  # noqa: E402
from ghost_ships.detectors import close_pairs_review as rv  # noqa: E402
from ghost_ships.validation import development, manifest, protocol  # noqa: E402
from test_close_pairs_day import DAY0, P, side_by_side, track  # noqa: E402
from test_ui_honesty import BANNED_STEMS, BANNED_WORDS  # noqa: E402

PAGE = ROOT / "dashboard/u2_review.html"
SNAP = "9" * 64
CFG = "466568343ac0add1"
DAYSLICE = {"development": {"start": "2024-01-02T00:00:00Z", "end": "2024-01-03T00:00:00Z",
                            "region": "ny_bight@test"}}
PROTOCOL = {"id": "cal-test", "rubric": "Judge the apparent side-by-side pattern, not intent.",
            "reason_codes": ["side_by_side_slow", "sparse_reports", "berth_context", "other"],
            "reviewers": ["reviewer-a", "reviewer-b"], "confidence": 0.95}


def world():
    """Synthetic GS-07 day -> events, display records, inventory, frame (several strata)."""
    fixes = []
    lat = 40.40
    for k in range(6):  # six pairs, varied duration so flagged and N1 strata both exist
        a, b = f"36700{k:03d}1", f"36700{k:03d}2"
        hours = (3, 5, 9, 1, 1.5, 3)[k]
        if k in (3, 4):  # fragmented: four short pieces 20 min apart (extent 2.33 h)
            for j in range(4):
                t0 = DAY0 + 3600 * k + j * 2400
                fixes += side_by_side(t0, t0 + 1200, lat=lat, a=a, b=b)
        else:
            fixes += side_by_side(DAY0 + 3600, DAY0 + 3600 + int(hours * 3600), lat=lat, a=a, b=b)
        lat += 0.02
    fixes = [f._replace(source_snapshot=SNAP) for f in fixes]
    run = cpd.run_day(fixes, P, DAY0, window_s=3600)
    events = disp.events_text(run["segments"]).encode()
    display = disp.display_records(run["segments"], fixes)
    inv = development.inventory(events, detector="gs07", source_snapshot=SNAP, config_hash=CFG,
                                expected_sha256=hashlib.sha256(events).hexdigest(), max_records=10000)
    frame = rv.build_frame(inv, gap_minutes=60, min_span_hours=2.0, slices=DAYSLICE)
    return {"inventory": inv, "display": display, "frame": frame, "events": events}


def draw(w, **kw):
    args = dict(flagged=3, unflagged=2, seed=7, config_seed=2024)
    args.update(kw)
    return u2.calibration_draw(w["frame"], PROTOCOL, **args)


def vote_doc(review, bundle_sha, reviewer, label_for, codes=("side_by_side_slow",)):
    ids = [i for s in review["draw"].values() for i in s["ids"]]
    return {"schema": u2.VOTES_SCHEMA, "manifest_fingerprint": review["fingerprint"],
            "protocol_id": review["protocol"]["id"], "reviewer": reviewer,
            "evidence_bundle_sha256": bundle_sha, "page_sha256": "p" * 64,
            "exported_at": "2026-12-14T12:00:00Z",
            "votes": [{"unit": i, "label": label_for(i), "reason_codes": list(codes), "note": "",
                       "voted_at": "2026-12-14T11:00:00Z"} for i in ids]}


class TestCalibrationDraw(unittest.TestCase):
    def setUp(self):
        self.w = world()

    def test_draw_is_labelled_calibration_reproducible_and_proportional(self):
        rec = draw(self.w)
        self.assertEqual((rec["schema"], rec["mode"]), (u2.CAL_SCHEMA, "calibration"))
        self.assertEqual(rec, draw(self.w))
        self.assertNotEqual(rec["fingerprint"], draw(self.w, seed=8)["fingerprint"])
        flagged = sum(q for s, q in rec["quotas"].items() if s.startswith("flagged:"))
        unflagged = sum(q for s, q in rec["quotas"].items() if s.startswith("unflagged:"))
        self.assertEqual((flagged, unflagged), (3, 2))
        units = {u["id"]: u for u in self.w["frame"]["units"]}
        for s, d in rec["draw"].items():
            self.assertTrue(all(units[i]["stratum"] == s for i in d["ids"]))
        self.assertEqual(rec["frame_hash"], protocol.fingerprint(self.w["frame"]["units"]))

    def test_seed_must_differ_from_the_holdout_seed(self):
        with self.assertRaisesRegex(ValueError, "distinct seed"):
            draw(self.w, seed=2024)

    def test_refuses_a_frame_that_holds_holdout_units(self):
        f = copy.deepcopy(self.w["frame"])
        f["units"][0]["slice"] = "holdout"
        with self.assertRaisesRegex(ValueError, "holdout"):
            u2.calibration_draw(f, PROTOCOL, flagged=3, unflagged=2, seed=7, config_seed=2024)

    def test_protocol_needs_two_reviewers_and_reason_codes(self):
        for bad in ({"reviewers": ["x"]}, {"reason_codes": []}, {"reviewers": ["x", "x"]},
                    {"rubric": " "}, {"confidence": 1.0}):
            with self.subTest(bad), self.assertRaises(ValueError):
                u2.calibration_draw(self.w["frame"], dict(PROTOCOL, **bad), flagged=3, unflagged=2,
                                    seed=7, config_seed=2024)


def many_strata_frame():
    """18 flagged strata of uneven size (one large, many singletons) plus one unflagged stratum."""
    units, n = [], 0
    sizes = [40] + [1] * 8 + [3] * 9
    for k, size in enumerate(sizes):
        for _ in range(size):
            units.append({"id": f"u{n:04d}", "group": f"u{n:04d}", "vessels": [f"36720{n:04d}"],
                          "slice": "development", "stratum": f"flagged:s{k:02d}"})
            n += 1
    for _ in range(25):
        units.append({"id": f"u{n:04d}", "group": f"u{n:04d}", "vessels": [f"36720{n:04d}"],
                      "slice": "development", "stratum": "unflagged:n1_fragmented"})
        n += 1
    return {"units": sorted(units, key=lambda u: u["id"]), "receipt_sha256": "r" * 64,
            "source_snapshot": SNAP, "config_hash": CFG, "rules": {}}


class TestFloorOneAllocation(unittest.TestCase):
    """Seshank on #11: floor-1 largest remainder, at least one unit per non-empty stratum."""

    def test_every_non_empty_stratum_gets_at_least_one_and_totals_hold(self):
        f = many_strata_frame()
        rec = u2.calibration_draw(f, PROTOCOL, flagged=30, unflagged=20, seed=7, config_seed=2024,
                                  allocation="floor1")
        flagged = {s: q for s, q in rec["quotas"].items() if s.startswith("flagged:")}
        self.assertEqual(len(flagged), 18)
        self.assertTrue(all(q >= 1 for q in flagged.values()))
        self.assertEqual(sum(flagged.values()), 30)
        self.assertEqual(rec["quotas"]["unflagged:n1_fragmented"], 20)
        self.assertEqual(rec["not_drawn"], {})
        self.assertEqual(rec["allocation"], "floor1")
        # the 12 units beyond the floor follow the strata's remaining size: the big one gets most
        self.assertGreater(flagged["flagged:s00"], 5)
        self.assertTrue(all(q <= p for s, q in flagged.items()
                            for p in [sum(u["stratum"] == s for u in f["units"])]))

    def test_floor_one_never_allocates_more_than_a_stratum_holds(self):
        self.assertEqual(u2._allocate_floor1({"a": 1, "b": 1}, 4), {"a": 1, "b": 1})
        self.assertEqual(u2._allocate_floor1({"a": 1, "b": 3, "c": 0}, 4), {"a": 1, "b": 3, "c": 0})

    def test_proportional_allocation_leaves_small_strata_undrawn(self):
        rec = u2.calibration_draw(many_strata_frame(), PROTOCOL, flagged=30, unflagged=20, seed=7,
                                  config_seed=2024)
        self.assertEqual(rec["allocation"], "proportional")
        self.assertTrue(rec["not_drawn"])

    def test_floor_one_needs_room_for_every_stratum_and_a_known_method(self):
        with self.assertRaisesRegex(ValueError, "floor-1"):
            u2.calibration_draw(many_strata_frame(), PROTOCOL, flagged=10, unflagged=20, seed=7,
                                config_seed=2024, allocation="floor1")
        with self.assertRaisesRegex(ValueError, "allocation"):
            u2.calibration_draw(many_strata_frame(), PROTOCOL, flagged=30, unflagged=20, seed=7,
                                config_seed=2024, allocation="other")

    def test_census_takes_every_unit_of_a_small_unflagged_stratum(self):
        f = many_strata_frame()
        rec = u2.calibration_draw(f, PROTOCOL, flagged=30, unflagged=25, seed=7, config_seed=2024,
                                  allocation="floor1")
        self.assertEqual(len(rec["draw"]["unflagged:n1_fragmented"]["ids"]), 25)
        self.assertEqual(rec["draw"]["unflagged:n1_fragmented"]["weight"], 1.0)


class TestCommittedCalibrationProtocols(unittest.TestCase):
    """Seshank's GS-10 settings for the calibration round (#11), committed verbatim."""

    def test_protocols_carry_the_agreed_codes_reviewers_and_sizes(self):
        g7 = json.loads((ROOT / "docs/u2_calibration_protocol_gs07.json").read_text())
        g6 = json.loads((ROOT / "docs/u2_calibration_protocol_gs06.json").read_text())
        self.assertEqual(g7["reason_codes"], ["side_by_side_slow", "passing_or_crossing", "berth_or_anchorage_context",
                                              "separation_varies", "sparse_or_gappy_reports", "speed_unknown", "other"])
        self.assertEqual(g6["reason_codes"], ["unexplained_silence", "reception_or_coverage_drop", "harbour_or_anchorage",
                                              "normal_transit_across_gap", "sparse_baseline", "other"])
        for g in (g6, g7):
            self.assertEqual(g["reviewers"], ["seshxnk14", "vidnyu"])
            self.assertEqual(g["adjudicator"], "shaahid-ahmed")
            self.assertEqual((g["calibration"]["seed"], g["calibration"]["allocation"]), (7, "floor1"))
            u2._protocol(g)  # loads as a protocol
        self.assertEqual((g7["calibration"]["flagged"], g7["calibration"]["unflagged"]), (30, 20))
        self.assertEqual((g6["calibration"]["flagged"], g6["calibration"]["unflagged"]), (30, 17))
        self.assertIn("Never judge intent", g6["rubric"])


class TestReviewSetGate(unittest.TestCase):
    def setUp(self):
        self.w = world()
        self.tmp = tempfile.TemporaryDirectory()
        self.d = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def write(self, name, doc):
        p = self.d / name
        p.write_text(json.dumps(doc))
        return p

    def holdout_manifest(self, ready=True):
        units = [dict(u, slice="holdout") for u in self.w["frame"]["units"]]
        units.append({"id": "cal-x", "group": "cal-x", "vessels": ["999999999"], "slice": "calibration",
                      "stratum": "flagged:x"})
        strata = sorted({u["stratum"] for u in units if u["slice"] == "holdout"})
        alloc = {}
        for kind in ("flagged", "unflagged"):
            names = [s for s in strata if s.startswith(kind + ":")]
            for i, n in enumerate(names):
                alloc[n] = 50 // len(names) + (1 if i < 50 % len(names) else 0)
        req = {"protocol": {"id": "h", "detector_version": "f52bdd9", "source_snapshot": SNAP,
                            "rubric": PROTOCOL["rubric"], "reason_codes": PROTOCOL["reason_codes"],
                            "reviewers": PROTOCOL["reviewers"], "confidence": 0.95, "unseen_vessels": False,
                            "slices": {"calibration": {"start": "2023-12-01T00:00:00Z", "end": "2023-12-02T00:00:00Z", "region": "r"},
                                       "holdout": {"start": "2024-01-02T00:00:00Z", "end": "2024-01-03T00:00:00Z", "region": "r"}}},
               "units": units, "allocations": alloc}
        import yaml
        cfg = yaml.safe_load((ROOT / "configs/config.yaml").read_text())
        if ready:
            cfg["validation"].update(promotion_min_adjudicable=10, promotion_max_interval_width=0.5)
        return manifest.prepare(req, cfg)

    def test_calibration_record_loads_and_tampering_is_caught(self):
        rec = draw(self.w)
        rs = u2.load_review_set(self.write("cal.json", rec), approved_path=self.write("a.json", {"approved": []}))
        self.assertEqual(rs["mode"], "calibration")
        bad = copy.deepcopy(rec)
        bad["draw"][next(iter(bad["draw"]))]["ids"].append("injected")
        with self.assertRaisesRegex(ValueError, "fingerprint"):
            u2.load_review_set(self.write("bad.json", bad), approved_path=self.d / "a.json")

    def test_holdout_manifest_needs_ready_status_and_po_approval(self):
        rec = self.holdout_manifest()
        path = self.write("m.json", rec)
        with self.assertRaisesRegex(ValueError, "not PO-approved"):
            u2.load_review_set(path, approved_path=self.write("a.json", {"approved": []}))
        ok = self.write("a2.json", {"approved": [{"fingerprint": rec["fingerprint"], "approved_by": "po",
                                                   "date": "2026-12-14"}]})
        rs = u2.load_review_set(path, approved_path=ok)
        self.assertEqual(rs["mode"], "holdout")
        self.assertEqual(rs["frame_hash"], rec["frame_hash"])
        blocked = self.holdout_manifest(ready=False)
        with self.assertRaisesRegex(ValueError, "blocked"):
            u2.load_review_set(self.write("b.json", blocked), approved_path=ok)

    def test_an_approved_but_edited_manifest_does_not_reproduce(self):
        rec = self.holdout_manifest()
        ok = self.write("a3.json", {"approved": [{"fingerprint": rec["fingerprint"]}]})
        stratum = next(s for s, d in rec["draw"].items() if d["ids"])
        rec["draw"][stratum]["ids"] = rec["draw"][stratum]["ids"][:-1]  # fingerprint left as approved
        with self.assertRaises(ValueError):
            u2.load_review_set(self.write("edited.json", rec), approved_path=ok)

    def test_committed_approved_list_starts_empty(self):
        doc = json.loads((ROOT / "docs/gs10_approved_manifests.json").read_text())
        self.assertEqual(doc["approved"], [])
        self.assertEqual(u2.APPROVED, ROOT / "docs/gs10_approved_manifests.json")


class TestBundle(unittest.TestCase):
    def setUp(self):
        self.w = world()
        self.rec = draw(self.w)
        self.rs = u2.review_set_from_calibration(self.rec)
        self.b = u2.build_bundle(self.rs, self.w["frame"], self.w["inventory"], self.w["display"])

    def test_bundle_holds_exactly_the_drawn_units_in_a_stratum_free_order(self):
        drawn = sorted(i for s in self.rec["draw"].values() for i in s["ids"])
        self.assertEqual(sorted(u["unit"] for u in self.b["units"]), drawn)
        self.assertEqual(self.b["review_fingerprint"], self.rec["fingerprint"])
        self.assertEqual(self.b["mode"], "calibration")
        self.assertEqual(self.b["protocol"]["reason_codes"], PROTOCOL["reason_codes"])

    def test_order_is_the_hash_of_fingerprint_and_unit_not_the_stratum(self):
        key = lambda i: hashlib.sha256((self.rec["fingerprint"] + i).encode()).hexdigest()
        got = [u["unit"] for u in self.b["units"]]
        self.assertEqual(got, sorted(got, key=key))

    def test_blinded_no_stratum_flag_or_detector_status_anywhere(self):
        text = json.dumps(self.b)
        for key in ('"status"', '"stratum"', '"evidence"', '"supported_hours"', '"degree"',
                    "candidate", "below_min_span", "flagged", "n1_fragmented", '"segment_key"'):
            self.assertNotIn(key, text)

    def test_each_unit_carries_its_members_observations(self):
        members = self.w["frame"]["members"]
        for u in self.b["units"]:
            self.assertEqual(len(u["segments"]), len(members[u["unit"]]))
            for s in u["segments"]:
                self.assertEqual(len(s["separation"]), s["n_contacts"])
                self.assertEqual(set(s["closest"]), {"t", "dist_m", "a", "b"})

    def test_frame_must_match_the_review_set(self):
        f = copy.deepcopy(self.w["frame"])
        f["units"][0]["stratum"] = "flagged:other"
        with self.assertRaisesRegex(ValueError, "frame"):
            u2.build_bundle(self.rs, f, self.w["inventory"], self.w["display"])
        with self.assertRaisesRegex(ValueError, "display"):
            u2.build_bundle(self.rs, self.w["frame"], self.w["inventory"], self.w["display"][1:])


class TestMemberBinding(unittest.TestCase):
    """The frame fingerprint covers units, not members: each member must belong to its unit (#102 review)."""

    def _cases(self):
        w7 = world()
        w6 = world06()
        rec6 = u2.calibration_draw(w6["frame"], PROTOCOL06, flagged=2, unflagged=1, seed=7, config_seed=2024)
        return [("gs07", u2.review_set_from_calibration(draw(w7)), w7, w7["display"]),
                ("gs06", u2.review_set_from_calibration(rec6), w6, None)]

    def _two_drawn_units_of_different_vessels(self, rs, frame):
        vessels = u2.frame_vessels(frame)
        ids = [i for s in sorted(rs["draw"]) for i in rs["draw"][s]["ids"]]
        for a in ids:
            for b in ids:
                if sorted(vessels[a]) != sorted(vessels[b]):
                    return a, b
        self.fail("fixture needs two drawn units with different vessels")

    def test_swapped_member_lists_are_refused(self):
        for det, rs, w, display in self._cases():
            with self.subTest(det):
                f = copy.deepcopy(w["frame"])
                a, b = self._two_drawn_units_of_different_vessels(rs, f)
                f["members"][a], f["members"][b] = f["members"][b], f["members"][a]
                with self.assertRaisesRegex(ValueError, "participants"):
                    u2.build_bundle(rs, f, w["inventory"], display)

    def test_unknown_member_refs_are_refused_with_a_value_error(self):
        for det, rs, w, display in self._cases():
            with self.subTest(det):
                f = copy.deepcopy(w["frame"])
                a, _ = self._two_drawn_units_of_different_vessels(rs, f)
                f["members"][a] = f["members"][a] + [det + ":not-in-the-inventory"]
                with self.assertRaisesRegex(ValueError, "not in the inventory"):
                    u2.build_bundle(rs, f, w["inventory"], display)


class TestMerge(unittest.TestCase):
    def setUp(self):
        self.w = world()
        self.rs = u2.review_set_from_calibration(draw(self.w))
        self.ids = [i for s in self.rs["draw"].values() for i in s["ids"]]

    def votes(self, who, fn, **kw):
        return vote_doc(self.rs, "b" * 64, who, fn, **kw)

    def test_agreeing_reviewers_resolve_and_feed_weighted(self):
        yes = lambda i: "pattern_supported"
        out = u2.merge(self.rs, [self.votes("reviewer-a", yes), self.votes("reviewer-b", yes)])
        self.assertEqual(out["status"], "resolved")
        self.assertEqual(out["mode"], "calibration")
        self.assertEqual(out["agreement_rate"], 1.0)
        self.assertEqual({u["label"] for u in out["units"]}, {"pattern_supported"})
        for s, d in out["strata"].items():
            self.assertEqual(d["population"], self.rs["draw"][s]["population"])
            self.assertEqual(d["weight"], self.rs["draw"][s]["weight"])
        self.assertEqual(out["weighted"]["support"], 1.0)
        self.assertEqual(out["units"][0]["votes"]["reviewer-a"][1], "side_by_side_slow")

    def test_reason_string_is_codes_joined_then_note(self):
        a = self.votes("reviewer-a", lambda i: "pattern_supported", codes=("sparse_reports", "berth_context"))
        a["votes"][0]["note"] = "moored"
        b = self.votes("reviewer-b", lambda i: "pattern_supported")
        out = u2.merge(self.rs, [a, b])
        u = next(x for x in out["units"] if x["unit"] == a["votes"][0]["unit"])
        self.assertEqual(u["votes"]["reviewer-a"][1], "berth_context; sparse_reports; moored")

    def test_disagreement_stays_unresolved_until_adjudicated(self):
        first = self.ids[0]
        a = self.votes("reviewer-a", lambda i: "pattern_supported")
        b = self.votes("reviewer-b", lambda i: "pattern_not_supported" if i == first else "pattern_supported")
        out = u2.merge(self.rs, [a, b])
        self.assertEqual((out["status"], out["unresolved"], out["weighted"]), ("needs_adjudication", [first], None))
        adj = {"schema": u2.ADJ_SCHEMA, "manifest_fingerprint": self.rs["fingerprint"], "adjudicator": "po",
               "decisions": [{"unit": first, "label": "insufficient_evidence", "reason_codes": ["other"], "note": ""}]}
        out = u2.merge(self.rs, [a, b], adjudication=adj)
        self.assertEqual(out["status"], "resolved")
        self.assertEqual(next(u for u in out["units"] if u["unit"] == first)["label"], "insufficient_evidence")
        self.assertLess(out["agreement_rate"], 1.0)

    def test_bad_inputs_fail_closed(self):
        yes = lambda i: "pattern_supported"
        good = lambda: [self.votes("reviewer-a", yes), self.votes("reviewer-b", yes)]
        cases = {
            "fingerprint": lambda v: v[0].__setitem__("manifest_fingerprint", "0" * 64),
            "unknown reviewer": lambda v: v[0].__setitem__("reviewer", "someone"),
            "same reviewer twice": lambda v: v[1].__setitem__("reviewer", "reviewer-a"),
            "missing unit": lambda v: v[0]["votes"].pop(),
            "extra unit": lambda v: v[0]["votes"].append(dict(v[0]["votes"][0], unit="not-drawn")),
            "duplicate vote": lambda v: v[0]["votes"].append(dict(v[0]["votes"][0])),
            "bad label": lambda v: v[0]["votes"][0].__setitem__("label", "maybe"),
            "no reason": lambda v: v[0]["votes"][0].__setitem__("reason_codes", []),
            "unknown code": lambda v: v[0]["votes"][0].__setitem__("reason_codes", ["made_up"]),
            "bundle mismatch": lambda v: v[1].__setitem__("evidence_bundle_sha256", "c" * 64),
            "schema": lambda v: v[0].__setitem__("schema", "other"),
        }
        for name, fn in cases.items():
            with self.subTest(name):
                v = good()
                fn(v)
                with self.assertRaises(ValueError):
                    u2.merge(self.rs, v)

    def test_adjudicator_must_not_be_a_reviewer_and_cannot_overrule_agreement(self):
        yes = lambda i: "pattern_supported"
        v = [self.votes("reviewer-a", yes), self.votes("reviewer-b", yes)]
        adj = {"schema": u2.ADJ_SCHEMA, "manifest_fingerprint": self.rs["fingerprint"], "adjudicator": "reviewer-a",
               "decisions": [{"unit": self.ids[0], "label": "pattern_not_supported", "reason_codes": ["other"], "note": ""}]}
        with self.assertRaisesRegex(ValueError, "adjudicator"):
            u2.merge(self.rs, v, adjudication=adj)
        adj["adjudicator"] = "po"
        with self.assertRaises(ValueError):  # resolve: adjudicate disagreements only
            u2.merge(self.rs, v, adjudication=adj)


class TestCli(unittest.TestCase):
    SCRIPT = ROOT / "scripts/u2_review.py"

    def run_cli(self, *args):
        import subprocess
        return subprocess.run([sys.executable, str(self.SCRIPT), *args], capture_output=True, text=True, cwd=ROOT)

    def test_draw_bundle_merge_chain_writes_private_files_once(self):
        w = world()
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            (d / "frame.json").write_text(json.dumps(w["frame"]))
            (d / "protocol.json").write_text(json.dumps(PROTOCOL))
            (d / "events.jsonl").write_bytes(w["events"])
            (d / "display.jsonl").write_text(disp.display_text(w["display"]))
            (d / "receipt.json").write_text(json.dumps({
                "selection": {"source_snapshot": SNAP}, "config_hash": CFG,
                "events": {"count": w["inventory"]["count"], "sha256": hashlib.sha256(w["events"]).hexdigest()}}))
            draw_args = ["draw", "--frame", str(d / "frame.json"), "--protocol", str(d / "protocol.json"),
                         "--flagged", "3", "--unflagged", "2", "--seed", "7", "--out", str(d / "cal.json")]
            r = self.run_cli(*draw_args)
            self.assertEqual(r.returncode, 0, r.stderr)
            self.assertEqual((d / "cal.json").stat().st_mode & 0o777, 0o600)
            self.assertNotEqual(self.run_cli(*draw_args).returncode, 0)  # write-once
            bad_seed = draw_args[:-2] + ["--out", str(d / "x.json")]
            bad_seed[bad_seed.index("7")] = "2024"
            self.assertEqual(self.run_cli(*bad_seed).returncode, 1)
            r = self.run_cli("bundle", "--review-set", str(d / "cal.json"), "--frame", str(d / "frame.json"),
                             "--events", str(d / "events.jsonl"), "--receipt", str(d / "receipt.json"),
                             "--display", str(d / "display.jsonl"), "--out", str(d / "bundle.json"))
            self.assertEqual(r.returncode, 0, r.stderr)
            self.assertNotIn("3670", r.stdout)
            bundle_text = (d / "bundle.json").read_text()
            rs = u2.load_review_set(d / "cal.json")
            sha = hashlib.sha256(bundle_text.encode()).hexdigest()
            for who in ("reviewer-a", "reviewer-b"):
                (d / f"{who}.json").write_text(json.dumps(vote_doc(rs, sha, who, lambda i: "pattern_supported")))
            r = self.run_cli("merge", "--review-set", str(d / "cal.json"), "--votes", str(d / "reviewer-a.json"),
                             "--votes", str(d / "reviewer-b.json"), "--out", str(d / "merged.json"))
            self.assertEqual(r.returncode, 0, r.stderr)
            self.assertIn('"status": "resolved"', r.stdout)
            self.assertEqual(json.loads((d / "merged.json").read_text())["mode"], "calibration")
            # A disagreement leaves a unit unresolved (label None); the CLI summary must still print.
            first = sorted(i for s_ in rs["draw"].values() for i in s_["ids"])[0]
            (d / "reviewer-b2.json").write_text(json.dumps(vote_doc(
                rs, sha, "reviewer-b", lambda i: "insufficient_evidence" if i == first else "pattern_supported")))
            r = self.run_cli("merge", "--review-set", str(d / "cal.json"), "--votes", str(d / "reviewer-a.json"),
                             "--votes", str(d / "reviewer-b2.json"), "--out", str(d / "merged2.json"))
            self.assertEqual(r.returncode, 0, r.stderr)
            summary = json.loads(r.stdout)
            self.assertEqual((summary["status"], summary["unresolved"]), ("needs_adjudication", 1))
            self.assertEqual(summary["labels"]["unresolved"], 1)

    def test_events_that_are_not_the_reviewed_file_are_refused(self):
        w = world()
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            rec = draw(w)
            (d / "cal.json").write_text(json.dumps(rec))
            (d / "frame.json").write_text(json.dumps(w["frame"]))
            (d / "events.jsonl").write_bytes(w["events"] + b"\n")
            (d / "display.jsonl").write_text(disp.display_text(w["display"]))
            (d / "receipt.json").write_text(json.dumps({
                "selection": {"source_snapshot": SNAP}, "config_hash": CFG,
                "events": {"count": w["inventory"]["count"], "sha256": hashlib.sha256(w["events"]).hexdigest()}}))
            r = self.run_cli("bundle", "--review-set", str(d / "cal.json"), "--frame", str(d / "frame.json"),
                             "--events", str(d / "events.jsonl"), "--receipt", str(d / "receipt.json"),
                             "--display", str(d / "display.jsonl"), "--out", str(d / "bundle.json"))
            self.assertEqual(r.returncode, 1)
            self.assertFalse((d / "bundle.json").exists())

    def test_default_bundle_path_is_git_ignored(self):
        import subprocess
        r = subprocess.run(["git", "check-ignore", "-q", "dashboard/data/u2_review_bundle.json"], cwd=ROOT)
        self.assertEqual(r.returncode, 0)


# ---- GS-06 bundles (gap units from coverage_gaps_review, #97) -----------------------------------

CORE06 = {"south": 40.0, "north": 41.0, "west": -74.5, "east": -73.0}
DEV06 = {"development": {"start": "2024-02-01T00:00:00Z", "end": "2024-03-01T00:00:00Z", "region": "test"}}
PROTOCOL06 = dict(PROTOCOL, id="cal-gs06", reason_codes=["silence_observed", "peers_present", "few_peers_nearby", "other"])


def gap06(v, day, start_h, end_h, cov="supported", sep_km=0.02):
    t = lambda h: f"2024-02-{day:02d}T{int(h):02d}:{int(round((h % 1) * 60)):02d}:00Z"
    ident = hashlib.sha256(f"{v}{day}{start_h}".encode()).hexdigest()[:32]
    bins = max(1, int((end_h - start_h) * 4))
    return {"participants": [v], "status": "final", "coverage_status": cov, "event_id": ident, "alert_id": None,
            "source_snapshot": SNAP, "config_hash": CFG, "window_start": t(start_h), "window_end": t(end_h),
            "geometry": {"type": "MultiPoint", "coordinates": [[-74.0, 40.5], [-74.0 + sep_km / 85, 40.5]]},
            "evidence": {"duration_minutes": (end_h - start_h) * 60, "endpoint_separation_km": sep_km,
                         "bin_minutes": 15, "peer_rule": "min_over_endpoints_inside_silence",
                         "peer_counts": [7] * bins, "supported_bins": bins if cov == "supported" else 0,
                         "supported_fraction": 1.0 if cov == "supported" else 0.0,
                         "observed_mean_peers": 7.0, "baseline_mean_peers": 8.0, "baseline_windows": 4,
                         "observed_to_baseline": 0.875 if cov == "supported" else 0.2,
                         "reasons": []}}


def world06():
    from ghost_ships.detectors import coverage_gaps as cg
    from ghost_ships.detectors import coverage_gaps_review as grv
    rows = [gap06("367100001", 3, 2, 4), gap06("367100001", 3, 4.5, 6, "coverage_drop"),
            gap06("367100002", 4, 1, 14, sep_km=3.0), gap06("367100003", 5, 1, 3, "coverage_drop"),
            gap06("367100004", 6, 1, 2), gap06("367100005", 7, 2, 9)]
    canon = "".join(json.dumps(r, sort_keys=True, allow_nan=False) + "\n" for r in sorted(rows, key=cg.event_sort_key))
    blob = "".join(json.dumps(r, sort_keys=True) + "\n" for r in rows).encode()
    inv = development.inventory(blob, detector="gs06", source_snapshot=SNAP, config_hash=CFG,
                                expected_sha256=hashlib.sha256(canon.encode()).hexdigest(), max_records=1000,
                                digest_mode="gs06-canonical")
    in_core = lambda lat, lon: CORE06["south"] <= lat <= CORE06["north"] and CORE06["west"] <= lon <= CORE06["east"]
    frame = grv.build_frame(inv, gap_minutes=60, stationary_max_km=0.1, slices=DEV06, in_core=in_core)
    return {"inventory": inv, "frame": frame, "events": blob, "canonical_sha": hashlib.sha256(canon.encode()).hexdigest()}


class TestGs06Bundle(unittest.TestCase):
    def setUp(self):
        self.w = world06()
        self.rec = u2.calibration_draw(self.w["frame"], PROTOCOL06, flagged=2, unflagged=1, seed=7, config_seed=2024)
        self.rs = u2.review_set_from_calibration(self.rec)
        self.b = u2.build_bundle(self.rs, self.w["frame"], self.w["inventory"])

    def test_bundle_holds_the_drawn_gap_units_with_their_observations(self):
        drawn = sorted(i for s in self.rec["draw"].values() for i in s["ids"])
        self.assertEqual(sorted(u["unit"] for u in self.b["units"]), drawn)
        self.assertEqual(self.b["detector"], "gs06")
        members = self.w["frame"]["members"]
        for u in self.b["units"]:
            self.assertEqual(len(u["gaps"]), len(members[u["unit"]]))
            for g in u["gaps"]:
                self.assertEqual(set(g), set(u2.GAP_FIELDS))
                self.assertEqual(set(g["endpoints"]), {"before", "after"})
                self.assertEqual(len(g["peer_counts"]), max(1, round(g["duration_minutes"] / 15)))

    def test_gap_bundle_is_blinded_to_the_detectors_classification(self):
        text = json.dumps(self.b)
        for leak in ('"coverage_status"', '"reasons"', '"supported_fraction"', '"supported_bins"',
                     '"observed_to_baseline"', '"status"', '"stratum"', "coverage_drop", "flagged",
                     "all_supported", "sparse_peers"):
            self.assertNotIn(leak, text)
        self.assertNotIn("candidate", text.lower())

    def test_close_pair_bundles_still_need_their_display_records(self):
        w = world()
        rs = u2.review_set_from_calibration(draw(w))
        with self.assertRaisesRegex(ValueError, "display"):
            u2.build_bundle(rs, w["frame"], w["inventory"])

    def test_unknown_frame_kinds_and_detector_mismatches_are_refused(self):
        f = dict(self.w["frame"], kind="other_frame")
        with self.assertRaisesRegex(ValueError, "frame kind"):
            u2.build_bundle(self.rs, f, self.w["inventory"])
        inv = dict(self.w["inventory"], detector="gs07")
        with self.assertRaisesRegex(ValueError, "inventory"):
            u2.build_bundle(self.rs, self.w["frame"], inv)

    def test_cli_builds_a_gs06_bundle_from_the_reviewed_record(self):
        import subprocess
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            (d / "cal.json").write_text(json.dumps(self.rec))
            (d / "frame.json").write_text(json.dumps(self.w["frame"]))
            (d / "events.jsonl").write_bytes(self.w["events"])
            (d / "record.json").write_text(json.dumps({
                "source_snapshot": SNAP, "config_hash": CFG, "events_sha256": self.w["canonical_sha"],
                "events_total": self.w["inventory"]["count"]}))
            args = [sys.executable, str(ROOT / "scripts/u2_review.py"), "bundle", "--review-set", str(d / "cal.json"),
                    "--frame", str(d / "frame.json"), "--events", str(d / "events.jsonl"),
                    "--record", str(d / "record.json"), "--out", str(d / "b.json")]
            r = subprocess.run(args, capture_output=True, text=True, cwd=ROOT)
            self.assertEqual(r.returncode, 0, r.stderr)
            self.assertEqual(json.loads((d / "b.json").read_text())["detector"], "gs06")
            # Not the reviewed file: GS-06 binds a canonical digest of the events, so edit one event
            # (a blank line would not change it).
            (d / "events.jsonl").write_bytes(self.w["events"].replace(b'"duration_minutes": 120', b'"duration_minutes": 121', 1))
            r = subprocess.run(args[:-1] + [str(d / "b2.json")], capture_output=True, text=True, cwd=ROOT)
            self.assertEqual(r.returncode, 1)


# ---- page --------------------------------------------------------------------------------------

def check_page(html):
    for needed in ("provenance-banner", "NO REVIEW BUNDLE LOADED", "data/u2_review_bundle.json", "peer-chart",
                   "CALIBRATION", "HOLDOUT", "reviewer-select", "rubric", "reason-codes",
                   "pattern_supported", "pattern_not_supported", "insufficient_evidence",
                   "export-votes", "gs17-u2-votes-v1", "crypto.subtle.digest", "separation-chart",
                   "Limits:", "progress"):
        if needed not in html:
            raise ValueError(f"page missing required element: {needed}")
    low = html.lower()
    for word in BANNED_WORDS + ("meeting", "transfer", "transshipment", "rendezvous"):
        if re.search(rf"\b{word}\b", low):
            raise ValueError(f"page uses accusatory or interpretive language: {word}")
    for stem in BANNED_STEMS:
        if stem in low:
            raise ValueError(f"page uses accusatory language: {stem}")
    script = html[html.index("<script>"):]
    for leak in ("stratum", "flagged", ".status", "candidate", "below_min_span", "degree",
                 "coverage_status", ".reasons", "supported_fraction", "observed_to_baseline", "coverage_drop"):
        if leak in script:
            raise ValueError(f"page script refers to a blinded field: {leak}")
    return True


class TestPage(unittest.TestCase):
    def setUp(self):
        self.html = PAGE.read_text()

    def test_page_meets_honesty_and_blinding_requirements(self):
        self.assertTrue(check_page(self.html))

    def test_rejects_a_page_that_shows_the_stratum(self):
        bad = self.html.replace("</script>", "const s = unit.stratum;</script>")
        with self.assertRaisesRegex(ValueError, "blinded"):
            check_page(bad)

    def test_rejects_interpretive_copy(self):
        with self.assertRaisesRegex(ValueError, "language"):
            check_page(self.html + "<p>a transfer at sea</p>")


SELFTEST = r"""
<script>
(function(){
  async function run(){
    if (!bundle) return setTimeout(run, 30);
    const out = {};
    out.banner = document.getElementById('provenance-banner').textContent;
    out.red = document.getElementById('provenance-banner').classList.contains('error');
    out.locked_before_reviewer = document.getElementById('label-pattern_supported').disabled;
    const sel = document.getElementById('reviewer-select'); sel.value = sel.options[1].value;
    sel.dispatchEvent(new Event('input'));
    out.unlocked = !document.getElementById('label-pattern_supported').disabled;
    out.n_units = bundle.units.length;
    out.inject_nodes = document.querySelectorAll('#evidence b').length;  // first unit is the edited one
    out.inject_text = document.getElementById('evidence').textContent.includes('<b>BENIGN-MARKUP</b>');
    document.dispatchEvent(new KeyboardEvent('keydown', {key: '1'}));  // a label, no reason code yet
    out.progress_label_only = document.getElementById('progress').textContent;
    for (let i = 0; i < bundle.units.length; i++) {
      document.dispatchEvent(new KeyboardEvent('keydown', {key: i % 2 ? '2' : '1'}));
      document.querySelector('#reason-codes input').click();
      out.dots = document.querySelectorAll('#separation-chart circle.dot, #peer-chart circle.dot').length;
      out.peer_chart = !!document.getElementById('peer-chart');
      document.dispatchEvent(new KeyboardEvent('keydown', {key: 'n'}));
    }
    out.progress = document.getElementById('progress').textContent;
    const doc = await buildExport();
    out.export = doc;
    out.text_has_blinded = /stratum|flagged|candidate|below_min_span|coverage_drop|all_supported|sparse_peers/.test(document.body.innerText);
    const pre = document.createElement('pre'); pre.id = 'selftest'; pre.textContent = JSON.stringify(out);
    document.body.appendChild(pre);
  }
  run();
})();
</script>
"""


def find_chrome():
    from test_ui_u1 import find_chrome as f
    return f()


@unittest.skipUnless(find_chrome(), "no headless Chrome/Chromium available")
class TestBrowser(unittest.TestCase):
    def serve(self, bundle):
        import functools
        import http.server
        import subprocess
        import threading
        with tempfile.TemporaryDirectory() as d:
            site = Path(d) / "site"
            (site / "data").mkdir(parents=True)
            (site / "u2_review.html").write_text(PAGE.read_text().replace("</body>", SELFTEST + "</body>"))
            text = json.dumps(bundle, sort_keys=True)
            (site / "data/u2_review_bundle.json").write_text(text)
            handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(site))
            handler.log_message = lambda *a: None
            srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
            threading.Thread(target=srv.serve_forever, daemon=True).start()
            self.addCleanup(srv.server_close)
            self.addCleanup(srv.shutdown)
            r = subprocess.run([find_chrome(), "--headless=new", "--disable-gpu", "--no-sandbox",
                                f"--user-data-dir={d}/profile", "--virtual-time-budget=8000", "--dump-dom",
                                f"http://127.0.0.1:{srv.server_address[1]}/u2_review.html"],
                               capture_output=True, text=True, timeout=90)
            m = re.search(r'<pre id="selftest">(.*?)</pre>', r.stdout, re.S)
            self.assertIsNotNone(m, r.stderr[-2000:])
            import html as h
            return json.loads(h.unescape(m.group(1))), text

    def test_a_reviewer_labels_every_gs06_gap_unit_and_exports_a_valid_vote_file(self):
        w = world06()
        rs = u2.review_set_from_calibration(u2.calibration_draw(w["frame"], PROTOCOL06, flagged=2, unflagged=1,
                                                                seed=7, config_seed=2024))
        bundle = u2.build_bundle(rs, w["frame"], w["inventory"])
        bundle["units"][0]["participants"][0] = "<b>BENIGN-MARKUP</b>"  # a hand-edited bundle
        out, text = self.serve(bundle)
        self.assertEqual(out["inject_nodes"], 0)
        self.assertTrue(out["inject_text"])
        self.assertTrue(out["peer_chart"])
        self.assertGreater(out["dots"], 0)
        self.assertFalse(out["text_has_blinded"])
        self.assertEqual(out["progress"], f"{out['n_units']} of {out['n_units']} labelled")
        doc = out["export"]
        self.assertEqual(doc["evidence_bundle_sha256"], hashlib.sha256(text.encode()).hexdigest())
        other = vote_doc(rs, doc["evidence_bundle_sha256"], "reviewer-a" if doc["reviewer"] == "reviewer-b"
                         else "reviewer-b", lambda i: "pattern_supported", codes=("silence_observed",))
        self.assertIn(u2.merge(rs, [doc, other])["status"], ("resolved", "needs_adjudication"))

    def test_a_reviewer_labels_every_unit_and_exports_a_valid_vote_file(self):
        import functools
        import http.server
        import subprocess
        import threading
        w = world()
        rs = u2.review_set_from_calibration(draw(w))
        bundle = u2.build_bundle(rs, w["frame"], w["inventory"], w["display"])
        bundle["units"][0]["participants"][0] = "<b>BENIGN-MARKUP</b>"  # a hand-edited bundle
        with tempfile.TemporaryDirectory() as d:
            site = Path(d) / "site"
            (site / "data").mkdir(parents=True)
            (site / "u2_review.html").write_text(PAGE.read_text().replace("</body>", SELFTEST + "</body>"))
            text = json.dumps(bundle, sort_keys=True)
            (site / "data/u2_review_bundle.json").write_text(text)
            handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(site))
            handler.log_message = lambda *a: None
            srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
            threading.Thread(target=srv.serve_forever, daemon=True).start()
            self.addCleanup(srv.server_close)
            self.addCleanup(srv.shutdown)
            r = subprocess.run([find_chrome(), "--headless=new", "--disable-gpu", "--no-sandbox",
                                f"--user-data-dir={d}/profile", "--virtual-time-budget=8000", "--dump-dom",
                                f"http://127.0.0.1:{srv.server_address[1]}/u2_review.html"],
                               capture_output=True, text=True, timeout=90)
            m = re.search(r'<pre id="selftest">(.*?)</pre>', r.stdout, re.S)
            self.assertIsNotNone(m, r.stderr[-2000:])
            import html as h
            out = json.loads(h.unescape(m.group(1)))
        self.assertTrue(out["banner"].startswith("CALIBRATION"), out["banner"])
        self.assertTrue(out["locked_before_reviewer"])
        self.assertTrue(out["unlocked"])
        self.assertFalse(out["text_has_blinded"])
        self.assertEqual(out["progress_label_only"], f"0 of {out['n_units']} labelled")
        self.assertEqual(out["inject_nodes"], 0)
        self.assertTrue(out["inject_text"])
        want = {u["unit"]: ("pattern_not_supported" if i % 2 else "pattern_supported")
                for i, u in enumerate(bundle["units"])}
        self.assertEqual({v["unit"]: v["label"] for v in out["export"]["votes"]}, want)
        self.assertEqual(out["progress"], f"{out['n_units']} of {out['n_units']} labelled")
        doc = out["export"]
        self.assertEqual(doc["evidence_bundle_sha256"], hashlib.sha256(text.encode()).hexdigest())
        self.assertEqual(doc["manifest_fingerprint"], rs["fingerprint"])
        other = vote_doc(rs, doc["evidence_bundle_sha256"], "reviewer-a" if doc["reviewer"] == "reviewer-b"
                         else "reviewer-b", lambda i: "pattern_supported")
        merged = u2.merge(rs, [doc, other])  # the page's export is accepted by the merge as is
        self.assertIn(merged["status"], ("resolved", "needs_adjudication"))


if __name__ == "__main__":
    unittest.main()
