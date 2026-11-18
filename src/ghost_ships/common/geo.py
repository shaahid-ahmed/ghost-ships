"""Pure-python geo helpers. No Spark/numpy dependency: unit-testable everywhere."""
from __future__ import annotations

import math

EARTH_M = 6_371_000.0
NM_PER_M = 1 / 1852.0


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in meters."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_M * math.asin(math.sqrt(a))


def implied_knots(lat1: float, lon1: float, t1_s: float,
                  lat2: float, lon2: float, t2_s: float) -> float:
    """Speed for an ordered pair. Non-positive dt requires separate QC."""
    dt_h = (t2_s - t1_s) / 3600.0
    if dt_h <= 0:
        raise ValueError("elapsed time must be positive; route same-time conflicts separately")
    return haversine_m(lat1, lon1, lat2, lon2) * NM_PER_M / dt_h


def is_teleport(lat1: float, lon1: float, t1_s: float,
                lat2: float, lon2: float, t2_s: float,
                max_knots: float = 50.0) -> bool:
    if t2_s <= t1_s:
        return False  # No speed conclusion; callers must retain conflict evidence.
    return implied_knots(lat1, lon1, t1_s, lat2, lon2, t2_s) > max_knots
