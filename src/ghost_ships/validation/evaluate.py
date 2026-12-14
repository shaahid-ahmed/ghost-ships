"""GS-10 stratum allocation and promotion-gate evaluation over merged U2 votes.

``evaluate_merge`` checks evidence sufficiency only (``protocol.gate``); it does not
itself verify that a holdout manifest fingerprint is approved in
``docs/gs10_approved_manifests.json`` (enforced separately by ``review_u2.load_review_set``).
"""
from __future__ import annotations

from . import protocol


def allocate_strata(counts: dict[str, int], *, total: int) -> dict[str, int]:
    """Allocate ``total`` draws across non-empty strata with a floor of 1 each."""
    nonempty = {s: n for s, n in counts.items() if n > 0}
    if not nonempty or total < len(nonempty):
        raise ValueError("total must be at least the number of non-empty strata")
    if total > sum(nonempty.values()):
        raise ValueError("total exceeds available population across non-empty strata")
    out = {s: 1 for s in nonempty}
    remaining = total - len(nonempty)
    if remaining == 0:
        return dict(sorted(out.items()))
    excess = {s: n - 1 for s, n in nonempty.items()}
    total_excess = sum(excess.values())
    if total_excess <= 0:
        raise ValueError("not enough population across strata for requested total")
    exact = {s: remaining * e / total_excess for s, e in excess.items()}
    for s in exact:
        out[s] += int(exact[s])
    shortfall = total - sum(out.values())
    for s in sorted(exact, key=lambda k: (-(exact[k] - int(exact[k])), k))[:shortfall]:
        out[s] += 1
    return dict(sorted(out.items()))


def _eval_group(strata: dict, *, confidence: float, minimum, max_width) -> dict:
    if not strata:
        return {"weighted": None, "interval_width": None, "gate": "blocked"}
    w = protocol.weighted([(d["population"], d["labels"]) for d in strata.values()], confidence=confidence)
    interval = w.get("interval")
    width = (interval[1] - interval[0]) if interval is not None else None
    return {"weighted": w, "interval_width": width, "gate": protocol.gate(w, minimum, max_width)}


def evaluate_merge(merged: dict, config: dict, *, allow_calibration: bool = False) -> dict:
    """Evaluate a resolved ``gs17-u2-merge-v1`` output against ``configs/config.yaml``."""
    if merged.get("schema") != "gs17-u2-merge-v1":
        raise ValueError("expected gs17-u2-merge-v1 merge output")
    mode = merged.get("mode")
    if mode not in ("holdout", "calibration") or (mode == "calibration" and not allow_calibration):
        raise ValueError("holdout merge required (pass allow_calibration=True for dry-runs)")
    if merged.get("status") != "resolved" or merged.get("weighted") is None:
        raise ValueError("merge must be resolved before promotion-gate evaluation")
    policy = config.get("validation") or {}
    minimum = policy.get("promotion_min_adjudicable")
    max_width = policy.get("promotion_max_interval_width")
    strata = merged.get("strata") or {}
    confidence = merged["weighted"]["confidence"]
    flagged = _eval_group({s: d for s, d in strata.items() if s.startswith("flagged:")},
                          confidence=confidence, minimum=minimum, max_width=max_width)
    unflagged = _eval_group({s: d for s, d in strata.items() if s.startswith("unflagged:")},
                            confidence=confidence, minimum=minimum, max_width=max_width)
    gate = "sufficient" if flagged["gate"] == "sufficient" and unflagged["gate"] == "sufficient" else "blocked"
    return {
        "schema": "gs10-evaluation-v1",
        "mode": mode,
        "review_fingerprint": merged["review_fingerprint"],
        "evidence_bundle_sha256": merged["evidence_bundle_sha256"],
        "agreement_rate": merged["agreement_rate"],
        "flagged": flagged,
        "unflagged": unflagged,
        "thresholds": {
            "promotion_min_adjudicable": minimum,
            "promotion_max_interval_width": max_width,
        },
        "gate": gate,
    }
