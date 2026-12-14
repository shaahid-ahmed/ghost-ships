"""Prepare private review metadata; never authorize opening a holdout or promotion."""
import argparse
from copy import deepcopy
from datetime import datetime
import json
import math
import os
from pathlib import Path
import re

from .protocol import fingerprint, split
from .sampling import draw_sample


def _text(value):
    return isinstance(value, str) and bool(value.strip())


def _window(record):
    if set(record) != {"start", "end", "region"} or not _text(record["region"]):
        raise ValueError("Each slice requires start, end and a versioned region reference")
    try:
        start, end = (datetime.fromisoformat(record[k].replace("Z", "+00:00"))
                      for k in ("start", "end"))
    except (ValueError, AttributeError):
        raise ValueError("Slice bounds must be ISO timestamps") from None
    if any(t.utcoffset() is None for t in (start, end)) or end <= start:
        raise ValueError("Slice bounds must have UTC offsets and positive duration")
    return start, end


def prepare(request, config):
    """Bind one detector's supplied frame to explicit protocol/config metadata.

    No detector or evidence files are read. Callers must verify actual unit
    membership in the declared windows/regions and group fragments upstream.
    Status is at most ready_for_owner_review, never frozen or approved.
    """
    request, config = deepcopy(request), deepcopy(config)
    if set(request) != {"protocol", "units", "allocations"}:
        raise ValueError("Expected protocol, units and allocations")
    spec, units, quotas = (request[k] for k in ("protocol", "units", "allocations"))
    required = {"id", "detector_version", "source_snapshot", "rubric", "reason_codes",
                "reviewers", "confidence", "unseen_vessels", "slices"}
    if set(spec) != required or not all(_text(spec[k]) for k in ("id", "detector_version", "rubric")):
        raise ValueError("Complete protocol metadata required")
    if not isinstance(spec["source_snapshot"], str) or not re.fullmatch("[0-9a-f]{64}", spec["source_snapshot"]):
        raise ValueError("A source snapshot SHA-256 is required")
    for field in ("reviewers", "reason_codes"):
        values = spec[field]
        if not isinstance(values, list) or not values or not all(map(_text, values)) or len(set(values)) != len(values):
            raise ValueError(f"Explicit distinct {field} required")
    if len(spec["reviewers"]) != 2 or type(spec["unseen_vessels"]) is not bool:
        raise ValueError("Two independent reviewers and an explicit unseen-vessel policy required")
    confidence = spec["confidence"]
    if type(confidence) not in (int, float) or not math.isfinite(confidence) or not 0 < confidence < 1:
        raise ValueError("Confidence must lie strictly between zero and one")
    slices = spec["slices"]
    if set(slices) != {"calibration", "holdout"}:
        raise ValueError("Both predeclared slices required")
    a, b = (_window(slices[k]) for k in ("calibration", "holdout"))
    if slices["calibration"]["region"] == slices["holdout"]["region"] and max(a[0], b[0]) < min(a[1], b[1]):
        raise ValueError("Same-region calibration and holdout windows overlap")
    seen_groups = set()
    for unit in units:
        if set(unit) != {"id", "group", "vessels", "slice", "stratum"}:
            raise ValueError("Frame metadata only; labels, rank and external matches are not accepted")
        if not all(_text(unit[k]) for k in ("id", "group", "slice", "stratum")):
            raise ValueError("Nonempty unit metadata required")
        if unit["group"] in seen_groups:
            raise ValueError("Group fragments into one review unit before sampling")
        seen_groups.add(unit["group"])
        vessels = unit["vessels"]
        if not isinstance(vessels, list) or not vessels or not all(map(_text, vessels)) or len(vessels) != len(set(vessels)):
            raise ValueError("Explicit distinct vessel references required")
        unit["vessels"] = sorted(vessels)
    request["units"] = sorted(units, key=lambda u: u["id"])
    partitions = split([(u["id"], u["group"], u["vessels"], u["slice"]) for u in units],
                       unseen=spec["unseen_vessels"])
    policy = config["validation"]
    if policy["reviewers_per_event"] != 2:
        raise ValueError("Protocol disagrees with the two-reviewer policy")
    groups = {name: [] for name in quotas}
    for name, count in quotas.items():
        if not _text(name) or name.split(":", 1)[0] not in {"flagged", "unflagged"}:
            raise ValueError("Strata must start with flagged: or unflagged:")
        if ":" not in name or not name.split(":", 1)[1].strip() or type(count) is not int or count <= 0:
            raise ValueError("Named strata and positive integer allocations required")
    for kind in ("flagged", "unflagged"):
        planned = policy[f"holdout_{kind}_sample_per_detector"]
        if type(planned) is not int or planned <= 0 or sum(n for key, n in quotas.items() if key.startswith(kind + ":")) != planned:
            raise ValueError("Stratum allocations must equal configured frame totals")
    for unit in units:
        if unit["slice"] == "holdout":
            if unit["stratum"] not in groups:
                raise ValueError("Every holdout unit must belong to an allocated stratum")
            groups[unit["stratum"]].append(unit["id"])
    # Also validate all frames/allocations when policy prevents returning a draw.
    sample = draw_sample(groups, quotas, seed=policy["sampling_seed"])
    blockers = []
    minimum, width = policy.get("promotion_min_adjudicable"), policy.get("promotion_max_interval_width")
    if minimum is None:
        blockers.append("promotion_min_adjudicable")
    elif type(minimum) is not int or minimum <= 0:
        raise ValueError("Minimum adjudicable count must be a positive integer")
    if width is None:
        blockers.append("promotion_max_interval_width")
    elif type(width) not in (int, float) or not math.isfinite(width) or not 0 < width <= 1:
        raise ValueError("Interval width must be finite and within (0, 1]")
    record = dict(schema="gs10-review-manifest-v1", request=request, config=config,
                  config_hash=fingerprint(config), partitions=partitions,
                  frame_hash=fingerprint(request["units"]), blockers=blockers,
                  status="blocked" if blockers else "ready_for_owner_review",
                  draw=None if blockers else sample)
    record["fingerprint"] = fingerprint(record)
    return record


def save(record, path):
    """Write once with owner-only permissions; never replace an existing record."""
    if record != prepare(record["request"], record["config"]):
        raise ValueError("Manifest does not reproduce from its inputs")
    payload = json.dumps(record, sort_keys=True, indent=2, allow_nan=False) + "\n"
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as stream:
        stream.write(payload)


def read(path):
    record = json.loads(Path(path).read_text())
    if record != prepare(record["request"], record["config"]):
        raise ValueError("Manifest changed or no longer reproduces")
    return record


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("request", help="Private protocol/frame JSON, without labels")
    parser.add_argument("--config", required=True, help="Repository YAML config")
    parser.add_argument("--out", required=True, help="Fresh private JSON path")
    args = parser.parse_args(argv)
    import yaml
    record = prepare(json.loads(Path(args.request).read_text()),
                     yaml.safe_load(Path(args.config).read_text()))
    save(record, args.out)
    print(json.dumps({key: record[key] for key in ("status", "blockers", "fingerprint")}))
    return int(record["status"] == "blocked")


if __name__ == "__main__":
    raise SystemExit(main())
