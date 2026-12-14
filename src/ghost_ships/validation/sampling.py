"""Draw a bounded review sample from an already separated eligible frame."""
import random


def draw_sample(groups: dict[str, list[str]], quotas: dict[str, int], *, seed: int) -> dict:
    """Sample unique review units uniformly without replacement within each stratum.

    The caller groups fragments and fixes strata and allocations before review.
    A short stratum contributes every available unit without reallocating its quota.
    """
    if groups.keys() != quotas.keys():
        raise ValueError("Each stratum needs exactly one allocation")
    if type(seed) is not int:
        raise ValueError("A reproducible integer seed is required")
    rng = random.Random(seed)
    seen = set()
    result = {}
    for name in sorted(groups):
        quota = quotas[name]
        if type(quota) is not int or quota <= 0:
            raise ValueError("Allocations must be positive integers")
        ids = groups[name]
        for unit in ids:
            if not isinstance(unit, str) or not unit.strip() or unit in seen:
                raise ValueError("Review IDs must be nonempty and unique across the frame")
            seen.add(unit)
        size = len(ids)
        count = min(size, quota)
        result[name] = {
            "ids": rng.sample(sorted(ids), count),
            "population": size,
            "requested": quota,
            "shortfall": quota - count,
            "probability": count / size if size else None,
            "weight": size / count if count else None,
        }
    return result
