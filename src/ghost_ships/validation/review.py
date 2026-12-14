"""Descriptive support for a single unweighted, adjudicated review sample."""
from math import sqrt
from statistics import NormalDist


def summarize(labels, *, confidence):
    labels = list(labels)
    allowed = {"pattern_supported", "pattern_not_supported", "insufficient_evidence"}
    if set(labels) - allowed or not 0 < confidence < 1:
        raise ValueError("Invalid review label or confidence level")
    total = len(labels)
    yes = labels.count("pattern_supported")
    unknown = labels.count("insufficient_evidence")
    n = total - unknown
    result = dict(total=total, adjudicable=n, supported=yes, unknown=unknown,
                  unknown_fraction=unknown / total if total else None,
                  bounds=(yes / total, (yes + unknown) / total) if total else None,
                  support=None, interval=None)
    if n:
        p = yes / n
        z = NormalDist().inv_cdf((1 + confidence) / 2)
        denominator = 1 + z*z/n
        center = (p + z*z/(2*n)) / denominator
        radius = z * sqrt(p*(1-p)/n + z*z/(4*n*n)) / denominator
        result.update(support=p, interval=(max(0, center-radius), min(1, center+radius)))
    return result
