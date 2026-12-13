"""T3 exploratory predicates only, NOT proof of a false physical identity.

GS-08 preserves contradictory points before cleaning, separates duplicate and
same-time conflict cases, and checks persistence/clock error. NOAA static fields
may be provider-corrected: raw broadcast identity churn is not recoverable from
them. Prototype defaults are not physical laws. See PLAN.md section 5.
The GS-08 evidence paths live in ``ghost_ships.detectors.identity_evidence``;
``is_clone`` here is only the separation predicate it reuses.
"""
from __future__ import annotations

from ghost_ships.common.geo import haversine_m, implied_knots, is_teleport


def is_clone(lat1: float, lon1: float, t1_s: float,
             lat2: float, lon2: float, t2_s: float,
             window_minutes: float = 10.0, min_sep_m: float = 50_000.0) -> bool:
    """Separation predicate only; no conclusion about physical identities."""
    return (abs(t2_s - t1_s) <= window_minutes * 60
            and haversine_m(lat1, lon1, lat2, lon2) >= min_sep_m)


def is_churn(n_distinct_identities: int, max_allowed: int = 5) -> bool:
    return n_distinct_identities > max_allowed


__all__ = ["haversine_m", "implied_knots", "is_teleport", "is_clone", "is_churn"]
