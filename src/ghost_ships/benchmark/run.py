"""Bounded event-ID parity and timing helpers for GS-11."""
from __future__ import annotations

from collections import Counter
import math
from statistics import median
import time


def timed(fn, *a, **k) -> tuple:
    t0 = time.perf_counter()
    out = fn(*a, **k)
    return out, time.perf_counter() - t0


def speedup(single_s: float, spark_s: float) -> float:
    if any(not math.isfinite(t) or t <= 0 for t in (single_s, spark_s)):
        raise ValueError("Speedup requires two finite positive durations")
    return single_s / spark_s


def measure(workload, expected_ids, *, repetitions: int) -> dict:
    """Time fresh bounded ID iterables against an independent reference.

    Materialize inside each timer and compare outside it. Exceptions propagate
    so the caller can record a failed workload without reporting partial timing.
    """
    if type(repetitions) is not int or repetitions < 1:
        raise ValueError("Specify a positive number of timed repetitions")
    expected = Counter(expected_ids)

    def run_once():
        ids, elapsed = timed(lambda: list(workload()))
        if Counter(ids) != expected:
            raise ValueError("Event ID parity failed, including multiplicity")
        return elapsed

    warmup = run_once()
    samples = [run_once() for _ in range(repetitions)]
    return {
        "count": sum(expected.values()),
        "warmup_seconds": warmup,
        "seconds": samples,
        "median_seconds": median(samples),
        "range_seconds": max(samples) - min(samples),
    }


def report(workload, expected_ids, *, repetitions, metadata):
    """Capture one bounded workload outcome, including driver overhead."""
    import platform
    import resource

    result = dict(metadata=dict(metadata), repetitions=repetitions,
                  platform=platform.system(), python=platform.python_version())
    start = time.process_time()
    try:
        timings = measure(workload, expected_ids, repetitions=repetitions)
    except Exception as error:
        result.update(status="failed", error=f"{type(error).__name__}: {error}")
    else:
        result.update(status="ok", timings=timings)
    result["driver_cpu_seconds"] = time.process_time() - start
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    result["driver_lifetime_peak_rss_native"] = peak
    return result
