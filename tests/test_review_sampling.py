import unittest

from ghost_ships.validation.sampling import draw_sample


class ReviewSampling(unittest.TestCase):
    def test_repeatable_with_known_inclusion_probabilities(self):
        groups = {"dense": ["a", "b", "c", "d"], "sparse": ["e"]}
        quotas = {"dense": 2, "sparse": 2}
        result = draw_sample(groups, quotas, seed=2024)
        reordered = {"sparse": ["e"], "dense": list(reversed(groups["dense"]))}
        self.assertEqual(result, draw_sample(reordered, quotas, seed=2024))
        self.assertEqual(len(result["dense"]["ids"]), 2)
        self.assertEqual(result["dense"]["probability"], 0.5)
        self.assertEqual(result["dense"]["weight"], 2)
        self.assertEqual(result["sparse"]["ids"], ["e"])
        self.assertEqual(result["sparse"]["shortfall"], 1)
        self.assertEqual(result["sparse"]["weight"], 1)

    def test_empty_frame_has_no_estimate(self):
        row = draw_sample({"a": []}, {"a": 2}, seed=1)["a"]
        self.assertIsNone(row["probability"])
        self.assertIsNone(row["weight"])
        self.assertEqual(row["shortfall"], 2)

    def test_reject_overlap_and_invalid_allocations(self):
        for groups, quotas in [
            ({"a": ["x"], "b": ["x"]}, {"a": 1, "b": 1}),
            ({"a": ["x", "x"]}, {"a": 1}),
            ({"a": ["x"]}, {}),
            ({"a": ["x"]}, {"a": 0}),
        ]:
            with self.subTest(groups=groups, quotas=quotas), self.assertRaises(ValueError):
                draw_sample(groups, quotas, seed=1)
