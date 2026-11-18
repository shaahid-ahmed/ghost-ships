"""Timing primitives only; GS-11 implements a fair benchmark harness.

Same inputs, semantics, resources, materialized outputs and declared floating
point tolerance; cold/startup vs warm measurements separated. No benchmark
results exist. A primitive timer is not a performance study. See PLAN.md.
"""
from __future__ import annotations

import time


def timed(fn, *a, **k) -> tuple:
    t0 = time.perf_counter()
    out = fn(*a, **k)
    return out, time.perf_counter() - t0


def speedup(single_s: float, spark_s: float) -> float:
    return single_s / spark_s if spark_s > 0 else 0.0
