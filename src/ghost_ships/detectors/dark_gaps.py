"""Gap-duration primitives, not a coverage-qualified detector.

GS-06 implements distinct-peer, baseline-aware, tri-state coverage evidence.
Nearby reporting cannot prove intent or reception at the missing vessel.
"""
from __future__ import annotations


def gap_minutes(t_prev_s: float, t_cur_s: float) -> float:
    return (t_cur_s - t_prev_s) / 60.0


def is_gap_candidate(t_prev_s: float, t_cur_s: float, min_minutes: float = 60.0) -> bool:
    return gap_minutes(t_prev_s, t_cur_s) > min_minutes


def survives_outage_filter(cell_hour_reports: int, min_reports: int = 5) -> bool:
    """Retired unsafe interface: report totals do not identify receiver outages."""
    raise NotImplementedError(
        "GS-06: distinct-peer exclusion, historical baseline, missing-input checks "
        "and supported/coverage_drop/unknown states are required; see PLAN.md."
    )
