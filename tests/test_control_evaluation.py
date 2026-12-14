import unittest
from ghost_ships.validation.controls import summarize_controls


class Controls(unittest.TestCase):
    def test_unrecovered_cases_are_retained(self):
        row = dict(cases=2, passed=1, recovered_exact=1, by_coverage={"unknown": 1})
        controls = dict.fromkeys(("focal_only", "local_outage", "far_endpoints", "missing_day", "no_baseline"), row)
        controls["contrast"] = {"holds": False}
        record = dict(controls=controls, ok=False, status="failed", source_snapshot="s", detector_version="v",
                      eval_date="d", config_hash="h", oracle_run="r")
        result = summarize_controls(record)
        self.assertEqual(result["scenarios"]["local_outage"]["failed"], 1)
        self.assertFalse(result["contrast"]["holds"])
        self.assertEqual(result["source_snapshot"], "s")
        row["passed"] = 3
        with self.assertRaises(ValueError):
            summarize_controls(record)
