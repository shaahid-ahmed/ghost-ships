"""T2 predicate helpers only, NOT a spatiotemporal encounter detector.

GS-07 implements neighboring-cell/time-bin candidates, exact checks, maximum
unsupported contact gaps, canonical pairs, stitching and port uncertainty.
Buckets can still be quadratic when crowded. The supplied duration is not
validated by this helper. See PLAN.md section 5.
"""
from __future__ import annotations


def contact_close(dist_m: float, max_m: float = 500.0) -> bool:
    return dist_m <= max_m


def contact_slow(sog1: float, sog2: float, max_knots: float = 1.0) -> bool:
    return sog1 <= max_knots and sog2 <= max_knots


def is_encounter(dist_m: float, sog1: float, sog2: float,
                 dur_h: float, km_from_port: float, cfg: dict) -> bool:
    return (contact_close(dist_m, cfg["encounter_max_meters"])
            and contact_slow(sog1, sog2, cfg["encounter_max_knots"])
            and dur_h >= cfg["encounter_min_hours"]
            and km_from_port >= cfg["encounter_min_km_from_port"])
