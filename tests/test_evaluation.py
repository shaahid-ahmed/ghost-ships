import unittest
from ghost_ships.validation.gfw import agreement


class Evaluation(unittest.TestCase):
    def test_support(self):
        from ghost_ships.validation.review import summarize
        row = summarize(["pattern_supported", "insufficient_evidence"], confidence=.95)
        self.assertEqual(row["bounds"], (.5, 1))
        self.assertAlmostEqual(row["interval"][0], .20655, places=4)
        self.assertIsNone(summarize(["insufficient_evidence"], confidence=.95)["support"])

    def test_matching(self):
        event = dict(id="a", kind="encounter", participants=["111111111", "222222222"],
                     start=0, end=10, lat=0, lon=0, identity_valid=True)
        ref = dict(event, id="b", participants=event["participants"][::-1])
        options = dict(time_tolerance_minutes=0, max_distance_km=1)
        result = agreement([event, dict(event,id="c")], [ref, ref], **options)
        self.assertEqual(result["project_fraction"], .5)
        self.assertEqual(result["reference_fraction"], 1)
        for change in [dict(participants=["333333333","222222222"]), dict(start=11,end=12), dict(lat=5)]:
            self.assertEqual(agreement([event], [dict(ref, **change)], **options)["matched"], 0)
        self.assertIsNone(agreement([event], [dict(ref,identity_valid=False)], **options)["project_fraction"])
        self.assertIsNone(agreement([], [], **options)["reference_fraction"])

    def test_dated_identity_requires_unique_full_coverage(self):
        from ghost_ships.validation.gfw import resolve_identity
        rows = [("111111111", 0, 20)]
        self.assertEqual(resolve_identity(rows, 2, 10, complete=True), "111111111")
        self.assertIsNone(resolve_identity(rows, 2, 10, complete=False))
        self.assertIsNone(resolve_identity(rows, 2, 21, complete=True))
        self.assertIsNone(resolve_identity(rows + [("222222222", 5, 6)], 2, 10, complete=True))

    def test_reassign_competing_matches(self):
        event = dict(kind="gap", participants=["111111111"], lat=0, lon=0, identity_valid=True)
        left = [dict(event,id="a",start=0,end=10),dict(event,id="b",start=0,end=1)]
        right = [dict(event,id="x",start=0,end=1),dict(event,id="y",start=9,end=10)]
        result = agreement(left,right,time_tolerance_minutes=0,max_distance_km=0)
        self.assertEqual(result["pairs"], {"a":"y", "b":"x"})
