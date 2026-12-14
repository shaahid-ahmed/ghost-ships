import json
from pathlib import Path
import tempfile
import unittest

from ghost_ships.validation import evaluate as ev


def _merged(*, mode="holdout", status="resolved", adjudicable=40, interval=(0.6, 0.8)):
    weighted = None
    if status == "resolved":
        weighted = {
            "population": 100,
            "adjudicable": adjudicable,
            "support": 0.7,
            "interval": list(interval) if interval is not None else None,
            "bounds": [0.65, 0.75],
            "unknown_fraction": 0.1,
            "confidence": 0.95,
        }
    return {
        "schema": "gs17-u2-merge-v1",
        "mode": mode,
        "review_fingerprint": "abc123",
        "evidence_bundle_sha256": "def456",
        "status": status,
        "unresolved": [] if status == "resolved" else ["u1"],
        "agreement_rate": 0.9,
        "units": [],
        "strata": {},
        "weighted": weighted,
    }


def _config(minimum=30, max_width=0.25):
    return {"validation": {"promotion_min_adjudicable": minimum, "promotion_max_interval_width": max_width}}


class TestAllocateStrata(unittest.TestCase):
    def test_floor_one_gives_every_nonempty_stratum_at_least_one(self):
        pops = {f"flagged:s{i}": 1 for i in range(8)}
        pops.update({f"flagged:b{i}": 50 for i in range(10)})
        alloc = ev.allocate_strata(pops, total=50)
        self.assertEqual(sum(alloc.values()), 50)
        self.assertTrue(all(v >= 1 for v in alloc.values()))
        self.assertEqual(set(alloc), set(pops))

    def test_skips_zero_population_strata_and_refuses_too_small_total(self):
        alloc = ev.allocate_strata({"flagged:a": 0, "flagged:b": 10, "flagged:c": 20}, total=5)
        self.assertEqual(set(alloc), {"flagged:b", "flagged:c"})
        self.assertEqual(sum(alloc.values()), 5)
        with self.assertRaises(ValueError):
            ev.allocate_strata({"flagged:a": 5, "flagged:b": 5}, total=1)
        with self.assertRaises(ValueError):
            ev.allocate_strata({"flagged:a": 3, "flagged:b": 3}, total=50)


class TestEvaluateMerge(unittest.TestCase):
    def test_blocked_when_po_thresholds_unset(self):
        rep = ev.evaluate_merge(_merged(), _config(minimum=None, max_width=None))
        self.assertEqual(rep["gate"], "blocked")

    def test_sufficient_when_holdout_resolved_and_within_thresholds(self):
        rep = ev.evaluate_merge(_merged(adjudicable=40, interval=(0.6, 0.8)), _config(minimum=30, max_width=0.25))
        self.assertEqual(rep["gate"], "sufficient")
        self.assertAlmostEqual(rep["interval_width"], 0.2)

    def test_refuses_calibration_unless_explicitly_allowed(self):
        with self.assertRaises(ValueError):
            ev.evaluate_merge(_merged(mode="calibration"), _config())
        rep = ev.evaluate_merge(_merged(mode="calibration"), _config(), allow_calibration=True)
        self.assertEqual(rep["mode"], "calibration")

    def test_refuses_unresolved_merge(self):
        with self.assertRaises(ValueError):
            ev.evaluate_merge(_merged(status="needs_adjudication"), _config())


class TestEvaluateCLI(unittest.TestCase):
    def test_cli_writes_report_and_refuses_overwrite(self):
        import sys
        sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
        import gs10_evaluate
        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            m = tmp / "merged.json"
            c = tmp / "config.yaml"
            o = tmp / "report.json"
            m.write_text(json.dumps(_merged()))
            c.write_text("validation:\n  promotion_min_adjudicable: 30\n  promotion_max_interval_width: 0.25\n")
            rc = gs10_evaluate.main(["--merged", str(m), "--config", str(c), "--out", str(o)])
            self.assertEqual(rc, 0)
            self.assertEqual(json.loads(o.read_text())["gate"], "sufficient")
            self.assertEqual(gs10_evaluate.main(["--merged", str(m), "--config", str(c), "--out", str(o)]), 1)


if __name__ == "__main__":
    unittest.main()
