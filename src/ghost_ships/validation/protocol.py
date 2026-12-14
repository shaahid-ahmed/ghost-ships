"""Review operations on predeclared frames. No holdout data are loaded here."""
from math import log, sqrt

from .review import summarize


def split(rows, *, unseen=False):
    """Validate preassigned time/region slices, keeping related fragments together."""
    partitions = {"calibration": [], "holdout": []}
    seen = set()
    owners = {}
    for unit, group, vessels, side in rows:
        if not unit or unit in seen or not group or side not in partitions:
            raise ValueError("Invalid unit, fragment group or slice")
        seen.add(unit)
        keys = [("group", group)]
        if unseen:
            if not vessels or not all(vessels):
                raise ValueError("Missing vessel identity")
            keys.extend(("vessel", vessel) for vessel in vessels)
        for key in keys:
            if owners.setdefault(key, side) != side:
                raise ValueError("Leakage across slices")
        partitions[side].append(unit)
    if not all(partitions.values()):
        raise ValueError("Both slices must contain units")
    return {side: sorted(ids) for side, ids in partitions.items()}


def resolve(votes, decision=None):
    """Retain two original independent reviews and any explicit adjudication."""
    if len(votes) != 2 or not all(votes):
        raise ValueError("Two distinct reviewers required")
    records = list(votes.values())
    if decision is not None:
        records.append(decision)
    for label, reason in records:
        if label not in {"pattern_supported", "pattern_not_supported", "insufficient_evidence"}:
            raise ValueError("Invalid label")
        if not reason.strip():
            raise ValueError("Record a reason")
    first, second = votes.values()
    agree = first[0] == second[0]
    if agree and decision is not None:
        raise ValueError("Adjudicate disagreements only")
    label = first[0] if agree else None
    if decision is not None:
        label = decision[0]
    return dict(votes=dict(votes), agreed=agree, decision=decision, label=label)


def weighted(strata, *, confidence):
    """Ratio of expanded totals for uniform draws without replacement per stratum.

    Simultaneous Hoeffding bounds on supported and unsupported totals use a
    union bound across both tails and all sampled strata. Census totals are exact.
    """
    strata = list(strata)
    if not 0 < confidence < 1:
        raise ValueError("Invalid confidence")
    population = adjudicable = 0
    yes = no = lower_yes = upper_yes = lower_no = upper_no = 0
    for size, labels in strata:
        labels = list(labels)
        n = len(labels)
        if type(size) is not int or size < n or (size and not n):
            raise ValueError("Every populated stratum needs a valid draw")
        if not size:
            continue
        row = summarize(labels, confidence=confidence)
        population += size
        adjudicable += row["adjudicable"]
        a = row["supported"] / n
        b = (row["adjudicable"] - row["supported"]) / n
        radius = 0 if n == size else sqrt(log(4 * len(strata) / (1-confidence)) / (2*n))
        yes += size * a
        no += size * b
        lower_yes += size * max(0, a-radius)
        upper_yes += size * min(1, a+radius)
        lower_no += size * max(0, b-radius)
        upper_no += size * min(1, b+radius)
    result = dict(population=population, adjudicable=adjudicable, support=None,
                  interval=None, bounds=None, unknown_fraction=None, confidence=confidence)
    if population:
        result["bounds"] = (yes/population, 1-no/population)
        result["unknown_fraction"] = max(0, 1-(yes+no)/population)
    if adjudicable:
        result["support"] = yes/(yes+no)
        low = lower_yes/(lower_yes+upper_no) if lower_yes else 0
        high = upper_yes/(upper_yes+lower_no) if lower_no else 1
        result["interval"] = (low, high)
    return result


def gate(result, minimum, max_width):
    """Evidence sufficiency only. Policy inputs must be frozen before review."""
    if type(minimum) is not int or minimum <= 0 or max_width is None:
        return "blocked"
    if not 0 < max_width <= 1 or result["adjudicable"] < minimum:
        return "blocked"
    if result["interval"] is None:
        return "blocked"
    low, high = result["interval"]
    return "sufficient" if high-low <= max_width else "blocked"


def agreement_rate(records):
    """Raw agreement before adjudication, including insufficient-evidence votes."""
    records = list(records)
    return sum(row["agreed"] for row in records) / len(records) if records else None


def fingerprint(record):
    """Hash a JSON-compatible protocol record with stable key ordering."""
    import hashlib
    import json

    payload = json.dumps(record, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(payload.encode()).hexdigest()
