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



class _FakeSpark:
    """Stands in for SparkSession.createDataFrame; records what reached it."""

    def __init__(self):
        self.received = None

    def createDataFrame(self, data, schema):
        self.received = list(data)
        return self.received


class _CountingRows:
    def __init__(self, rows):
        self._it = iter(rows)
        self.pulled = 0

    def __iter__(self):
        return self

    def __next__(self):
        row = next(self._it)
        self.pulled += 1
        return row


class TestDriverInputBound(unittest.TestCase):
    """Review PR #41: the driver-side loader buffered every input row before any bound."""

    def test_loader_requires_an_explicit_bound(self):
        from ghost_ships.detectors.identity_evidence_spark import positions_frame
        rows = base.positions(base.spec("00:00:00", base.NY))
        with self.assertRaises(TypeError):
            positions_frame(_FakeSpark(), rows)  # no implicit unbounded default
        for bad in (0, -1, 2.5, True):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "max_rows"):
                positions_frame(_FakeSpark(), rows, max_rows=bad)

    def test_loader_stops_at_the_first_row_over_the_bound(self):
        from ghost_ships.detectors.identity_evidence_spark import positions_frame
        rows = base.positions(*(base.spec(f"00:0{i}:00", base.NY) for i in range(10)))
        source, spark = _CountingRows(rows), _FakeSpark()
        with self.assertRaisesRegex(ValueError, "max_rows=3"):
            positions_frame(spark, source, max_rows=3)
        self.assertLessEqual(source.pulled, 4)
        self.assertIsNone(spark.received)  # nothing handed to Spark

    def test_rows_at_the_bound_are_loaded_unchanged(self):
        from ghost_ships.detectors.identity_evidence_spark import POSITION_FIELDS, positions_frame
        rows = base.positions(*(base.spec(f"00:0{i}:00", base.NY) for i in range(3)))
        spark = _FakeSpark()
        positions_frame(spark, iter(rows), max_rows=3)
        self.assertEqual(spark.received, [tuple(r[k] for k in POSITION_FIELDS) for r in rows])


if __name__ == "__main__":
    unittest.main()
