"""Pure-python tests: run with `make test`, no Spark/cluster needed."""
import sys
import os
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from ghost_ships.common.geo import haversine_m, implied_knots, is_teleport
from ghost_ships.detectors.dark_gaps import is_gap_candidate, survives_outage_filter
from ghost_ships.detectors.encounters import is_encounter
from ghost_ships.detectors.spoofing import is_clone, is_churn
from ghost_ships.detectors.scoring import composite, band


class TestGeo(unittest.TestCase):
    def test_haversine_nyc_la_km(self):
        m = haversine_m(40.71, -74.0, 34.05, -118.25)
        self.assertTrue(3_800_000 < m < 4_100_000)

    def test_impossible_jump_is_teleport(self):
        # NYC -> LA in 60 s is not a boat
        self.assertTrue(is_teleport(40.71, -74.0, 0, 34.05, -118.25, 60))
        # 10 m in 60 s is a boat
        self.assertFalse(is_teleport(40.71, -74.0, 0, 40.7101, -74.0, 60))

    def test_nonpositive_dt_is_not_a_speed_event(self):
        self.assertFalse(is_teleport(0, 0, 100, 0, 0, 100))
        self.assertFalse(is_teleport(0, 0, 100, 1, 1, 100))
        self.assertFalse(is_teleport(0, 0, 100, 1, 1, 99))
        with self.assertRaises(ValueError):
            implied_knots(0, 0, 100, 1, 1, 100)


class TestDetectors(unittest.TestCase):
    def test_gap_candidate(self):
        self.assertTrue(is_gap_candidate(0, 7200, 60))
        self.assertFalse(is_gap_candidate(0, 1200, 60))

    def test_outage_filter(self):
        for count in (0, 50):
            with self.assertRaisesRegex(NotImplementedError, "peer"):
                survives_outage_filter(count)

    def test_encounter(self):
        cfg = {"encounter_max_meters": 500, "encounter_max_knots": 1.0,
               "encounter_min_hours": 2.0, "encounter_min_km_from_port": 10.0}
        self.assertTrue(is_encounter(200, 0.2, 0.3, 2.5, 50, cfg))
        self.assertFalse(is_encounter(200, 0.2, 0.3, 2.5, 2, cfg))   # too close to port
        self.assertFalse(is_encounter(200, 5.0, 0.3, 2.5, 50, cfg))  # moving, not meeting

    def test_clone_and_churn(self):
        self.assertTrue(is_clone(40.0, -70.0, 0, 35.0, -75.0, 300))
        self.assertFalse(is_clone(40.0, -70.0, 0, 40.01, -70.01, 300))
        self.assertTrue(is_churn(8))
        self.assertFalse(is_churn(3))

    def test_score_bands(self):
        w = {"dark": 0.5, "encounter": 0.5}
        self.assertEqual(band(composite({"dark": 1.0, "encounter": 1.0}, w)), "HIGH")
        self.assertIsNone(composite({}, w))
        self.assertIsNone(composite({"dark": 1.0}, w))
        self.assertEqual(band(None), "UNKNOWN")
        self.assertEqual(composite({"dark": 0.0, "encounter": 0.0}, w), 0.0)
        with self.assertRaises(ValueError):
            composite({"dark": 2.0}, {"dark": 1.0})
        with self.assertRaises(ValueError):
            composite({"dark": 1.0}, {"dark": -1.0})


if __name__ == "__main__":
    unittest.main()
