"""GS-08 Spark path: the per-vessel batcher enforces the bound while buffering.

Review (PR for t3/gs-08-spark): the limit was only checked after a whole MMSI group was
buffered, so one huge group could exhaust executor memory first. These tests need no
Spark: they drive the batcher with plain row objects.
"""
import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))

import test_identity_evidence as base  # noqa: E402
from ghost_ships.detectors.identity_evidence import check_identity_evidence  # noqa: E402


class _Row:
    def __init__(self, rec):
        self._rec = rec

    def asDict(self):
        return dict(self._rec)


class _Counting:
    """Iterator that records how many rows the consumer pulled."""

    def __init__(self, recs):
        self._it = iter(recs)
        self.pulled = 0

    def __iter__(self):
        return self

    def __next__(self):
        row = _Row(next(self._it))
        self.pulled += 1
        return row


def settings():
    p = base.params()
    return {k: getattr(p, k) for k in p.__dataclass_fields__}


class TestPerVesselBatching(unittest.TestCase):
    def test_bound_is_enforced_while_buffering(self):
        from ghost_ships.detectors.identity_evidence_spark import per_vessel_results
        rows = base.positions(*(base.spec(f"00:{i:02d}:00", base.NY) for i in range(50)))
        source = _Counting(rows)
        with self.assertRaisesRegex(ValueError, "max_records_per_mmsi"):
            list(per_vessel_results(source, settings(), 3))
        self.assertLessEqual(source.pulled, 4)  # stops at the first row over the bound

    def test_groups_at_the_bound_are_fine_and_match_the_reference(self):
        from ghost_ships.detectors.identity_evidence_spark import per_vessel_results
        a = [base.spec(f"00:0{i}:00", base.NY, mmsi="368000001") for i in range(3)]
        b = [base.spec(f"00:0{i}:00", base.FAR, mmsi="368000002") for i in range(3)]
        rows = base.positions(*a, *b)
        out = list(per_vessel_results(iter(_Row(r) for r in rows), settings(), 3))
        self.assertEqual([m for m, _ in out], ["368000001", "368000002"])
        for mmsi, res in out:
            want = check_identity_evidence([r for r in rows if r["mmsi"] == mmsi],
                                           base.params(), max_records=3)
            self.assertEqual(res, want)

    def test_a_large_later_group_fails_after_smaller_ones(self):
        from ghost_ships.detectors.identity_evidence_spark import per_vessel_results
        small = [base.spec("00:00:00", base.NY, mmsi="368000001")]
        big = [base.spec(f"00:{i:02d}:00", base.FAR, mmsi="368000002") for i in range(20)]
        source = _Counting(base.positions(*small, *big))
        with self.assertRaisesRegex(ValueError, "368000002"):
            list(per_vessel_results(source, settings(), 5))
        self.assertLessEqual(source.pulled, 1 + 6)


if __name__ == "__main__":
    unittest.main()
