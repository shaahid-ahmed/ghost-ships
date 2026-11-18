"""Experimental review-priority arithmetic, not a calibrated probability.

Production composite scoring is disabled in config. Missing input is unknown,
not a negative finding. No weights are learned from GFW pseudo-labels.
"""
from __future__ import annotations
import math


def composite(signals: dict[str, float], weights: dict[str, float]) -> float | None:
    if any(not math.isfinite(w) or w < 0 for w in weights.values()):
        raise ValueError("weights must be finite and non-negative")
    active = {key: w for key, w in weights.items() if w > 0}
    if not active or any(signals.get(key) is None for key in active):
        return None
    if any(not math.isfinite(signals[key]) or not 0 <= signals[key] <= 1 for key in active):
        raise ValueError("signals must be finite in [0, 1]")
    return sum(signals[key] * w for key, w in active.items()) / sum(active.values())


def band(score: float | None) -> str:
    if score is None:
        return "UNKNOWN"
    if not math.isfinite(score) or not 0 <= score <= 1:
        raise ValueError("score must be finite in [0, 1]")
    if score >= 0.7:
        return "HIGH"
    if score >= 0.4:
        return "MEDIUM"
    return "LOW"
