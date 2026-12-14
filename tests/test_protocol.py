import unittest
from ghost_ships.validation import protocol as p

YES = "pattern_supported"
NO = "pattern_not_supported"
UNKNOWN = "insufficient_evidence"


class Protocol(unittest.TestCase):
    def test_split(self):
        rows = [("a", "g", ["1"], "calibration"), ("b", "h", ["1"], "holdout")]
        self.assertEqual(p.split(rows)["holdout"], ["b"])
        with self.assertRaises(ValueError):
            p.split(rows, unseen=True)
        with self.assertRaises(ValueError):
            p.split(rows + [("c", "g", ["2"], "holdout")])

    def test_blind_conflict(self):
        votes = {"A": (YES, "observed"), "B": (UNKNOWN, "sparse")}
        self.assertIsNone(p.resolve(votes)["label"])
        self.assertEqual(p.resolve(votes, (NO, "reviewed"))["label"], NO)
        with self.assertRaises(ValueError):
            p.resolve({"A": (YES, "")})

    def test_weight_and_gate(self):
        result = p.weighted([(100, [YES]), (1, [NO])], confidence=.95)
        self.assertAlmostEqual(result["support"], 100/101)
        self.assertEqual(p.gate(result, None, None), "blocked")
        self.assertEqual(p.gate(result, 2, .01), "blocked")
        census = p.weighted([(3, [YES, NO, UNKNOWN])], confidence=.95)
        self.assertEqual(census["interval"], (.5, .5))
        self.assertEqual(p.gate(census, 2, .1), "sufficient")
        empty = p.weighted([(1, [UNKNOWN])], confidence=.95)
        self.assertEqual(p.gate(empty, 1, .1), "blocked")

    def test_audit(self):
        votes = {"a": (YES, "seen"), "b": (NO, "unclear")}
        self.assertEqual(p.agreement_rate([p.resolve(votes, (NO, "resolved"))]), 0)
        self.assertIsNone(p.agreement_rate([]))
        record = dict(seed=2024, frame=["x"], rubric="draft")
        self.assertEqual(p.fingerprint(record), p.fingerprint(dict(reversed(list(record.items())))))
        self.assertNotEqual(p.fingerprint(record), p.fingerprint(dict(record, seed=1)))
