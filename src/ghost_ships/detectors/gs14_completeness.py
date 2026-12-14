"""GS-14 completion check: may a full-year 2024 Q1 claim be made from these runs? (draft slice)

GS-14 acceptance: all 366 expected days accounted for with checksum and detector completion
manifests; missing days block a full-year claim; boundary contexts and censoring recorded.

The run unit is the merged GS-06 month run: a ``q1_month_spec`` (the exact days, source
SHA-256 per day and source snapshot, from ``scripts/q1_month.py template/prepare``) and its
``yarn_month`` report record (``scripts/q1_month.py report``: 17 checks, ``status: passed``).
This module checks a set of such (record, spec) pairs; it reads no data and runs nothing.

A run is accepted only if its record passed with every check true, it binds to exactly the
spec given (spec SHA-256, snapshot recomputed from the spec's hashes, config, detector,
region), its evaluation days are the whole month, and its source days are exactly its
baseline days (``coverage_baseline_days`` from the GS-06 config, 28 today) plus its evaluation
days, each with a lowercase SHA-256. Across accepted runs:
one detector version, config hash and region; a source day that appears in several specs
has one SHA-256 everywhere (and equals ``source_manifest`` if one is given). The year is
``complete`` only if each of the 366 days of 2024 is evaluated by exactly one accepted run.
Anything else is ``incomplete``, with the missing, duplicated and rejected days listed: a
missing day blocks the claim, it is never filled in or skipped.

Recorded, not judged: the baseline days outside 2024 (December 2023 for January) and their
hashes, and per run the events censored at the run's own window end (for December, at the
end of the year).
"""
from __future__ import annotations

import calendar
import datetime as dt
import hashlib
import json
import re

from ghost_ships.detectors import coverage_gaps as cg

YEAR = 2024
SHA = re.compile(r"[0-9a-f]{64}\Z")


def year_days(year: int = YEAR) -> list[str]:
    first = dt.date(year, 1, 1)
    n = 366 if calendar.isleap(year) else 365
    return [(first + dt.timedelta(days=k)).isoformat() for k in range(n)]


def month_days(month: str) -> list[str]:
    y, m = map(int, month.split("-"))
    return [f"{y:04d}-{m:02d}-{d:02d}" for d in range(1, calendar.monthrange(y, m)[1] + 1)]


def snapshot_id(source_sha256: dict) -> str:
    """Same identifier as q1_pilot.source_snapshot_id (kept here so the check reads no data)."""
    return hashlib.sha256(json.dumps(sorted(source_sha256.items())).encode()).hexdigest()


def pilot_days_map(selection: dict, year: int = YEAR) -> dict:
    """Month -> preselected pilot day from a ``gs14_pilot_days`` record (PO rule, #15).

    Shape only: the seed recomputation is ``scripts/gs14_pilot_days.py --check``, and the PO
    sign-off on #15 is what anchors the committed selection."""
    if not isinstance(selection, dict) or selection.get("kind") != "gs14_pilot_days" or selection.get("year") != year:
        raise ValueError(f"not a {year} gs14_pilot_days record")
    pilots = selection.get("pilots")
    months = [f"{year}-{m:02d}" for m in range(1, 13)]
    if not isinstance(pilots, dict) or sorted(pilots) != months:
        raise ValueError("pilot selection must name exactly one day for each month of the year")
    out = {}
    for month in months:
        day = pilots[month].get("day") if isinstance(pilots[month], dict) else None
        if day not in month_days(month):
            raise ValueError(f"pilot day {day!r} is not a day of {month}")
        out[month] = day
    return out


def check_run(record: dict, spec: dict, spec_bytes: bytes, *, baseline_days: int,
              config_hash: str, pilot_days: dict) -> list[str]:
    """Reasons this (record, spec) pair cannot count toward the year; empty if accepted.

    ``spec`` must be ``json.loads(spec_bytes)``; ``check_year`` parses it so the two cannot differ."""
    bad = []
    if record.get("record_kind") == "threshold_rerun" or record.get("gs14_month") is False:
        bad.append("record is a threshold re-run, not a GS-14 month (PO release on #11)")
    if record.get("status") != "passed" or record.get("ok") is not True:
        bad.append("record status is not passed")
    if record.get("mode") != "yarn_month":
        bad.append("record is not a yarn_month report")
    checks = record.get("checks")
    if not isinstance(checks, dict) or not checks or not all(v is True for v in checks.values()):
        bad.append("not every report check is true")
    if spec.get("kind") != "q1_month_spec":
        bad.append("spec is not a q1_month_spec")
    month = spec.get("month")
    try:
        evals = month_days(month)
    except (AttributeError, TypeError, ValueError):
        return bad + ["spec month is not YYYY-MM"]
    if record.get("month") != month:
        bad.append("record and spec months differ")
    pilot = record.get("pilot_day_check") if isinstance(record.get("pilot_day_check"), dict) else {}
    if pilot.get("day") != pilot_days.get(month):
        bad.append(f"pilot day {pilot.get('day')!r} is not the preselected day {pilot_days.get(month)!r} "
                   f"for {month} (PO rule, #15)")
    receipt = record.get("receipt") or {}
    if receipt.get("spec_sha256") != hashlib.sha256(spec_bytes).hexdigest():
        bad.append("record is not bound to this spec file (receipt.spec_sha256)")
    if spec.get("eval_dates") != evals:
        bad.append("spec does not evaluate every day of its month")
    first = dt.date.fromisoformat(evals[0])
    baseline = [(first - dt.timedelta(days=k)).isoformat() for k in range(baseline_days, 0, -1)]
    if spec.get("baseline_dates") != baseline:
        bad.append(f"spec baseline is not the {baseline_days} days before the month")
    hashes = spec.get("source_sha256")
    if not isinstance(hashes, dict) or sorted(hashes) != sorted(baseline + evals):
        bad.append("spec source days are not exactly baseline + evaluation days")
    elif not all(isinstance(v, str) and SHA.fullmatch(v) for v in hashes.values()):
        bad.append("spec source hash is not a lowercase SHA-256")
    elif snapshot_id(hashes) != spec.get("source_snapshot"):
        bad.append("spec source_snapshot does not match its source hashes")
    for key in ("source_snapshot", "config_hash", "detector_version"):
        if record.get(key) != spec.get(key):
            bad.append(f"record and spec {key} differ")
    if record.get("region") != spec.get("region"):
        bad.append("record and spec region differ")
    if record.get("config_hash") != config_hash:
        bad.append("run used a different GS-06 config than the one checked against")
    return bad


def check_year(runs, *, cfg: dict, pilot_days: dict, source_manifest: dict | None = None,
               year: int = YEAR) -> dict:
    """``runs``: iterable of (name, record dict, spec file bytes). Returns the verdict.

    The spec is parsed here from the exact bytes whose SHA-256 the record must carry. ``cfg`` is
    the GS-06 config (``configs/config.yaml``): the baseline length is its
    ``coverage_baseline_days``, and every run must carry its config hash. ``pilot_days`` is the
    ``gs14_pilot_days`` record: a run counts only if its pilot is its month's preselected day."""
    params = cg._params(cfg)
    baseline_days = params["coverage_baseline_days"]
    if type(baseline_days) is not int or baseline_days <= 0:
        raise ValueError("coverage_baseline_days must be a positive whole number of days")
    config_hash = cg.config_hash(params)
    pilots = pilot_days_map(pilot_days, year)
    days = year_days(year)
    accepted, rejected = [], {}
    for name, record, spec_bytes in runs:
        try:
            spec = json.loads(spec_bytes)
        except ValueError:
            rejected[name] = ["spec is not JSON"]
            continue
        if not isinstance(spec, dict) or not isinstance(record, dict):
            rejected[name] = ["record or spec is not a JSON object"]
            continue
        reasons = check_run(record, spec, spec_bytes, baseline_days=baseline_days, config_hash=config_hash,
                            pilot_days=pilots)
        if reasons:
            rejected[name] = reasons
        else:
            accepted.append((name, record, spec))

    problems = []
    for key in ("detector_version", "config_hash"):
        values = sorted({str(r.get(key)) for _, r, _ in accepted})
        if len(values) > 1:
            problems.append(f"runs disagree on {key}: {values}")
    regions = {json.dumps(r.get("region"), sort_keys=True) for _, r, _ in accepted}
    if len(regions) > 1:
        problems.append(f"runs disagree on region: {sorted(regions)}")

    seen: dict[str, str] = {}
    conflicts = set()
    for _, _, spec in accepted:
        for day, h in spec["source_sha256"].items():
            if seen.setdefault(day, h) != h:
                conflicts.add(day)
    if source_manifest is not None:
        for day, h in seen.items():
            if day in source_manifest and source_manifest[day] != h:
                conflicts.add(day)
    if conflicts:
        problems.append(f"source days with conflicting SHA-256: {sorted(conflicts)}")

    evaluated: dict[str, list[str]] = {}
    for name, _, spec in accepted:
        for day in spec["eval_dates"]:
            evaluated.setdefault(day, []).append(name)
    year_set = set(days)
    missing = [d for d in days if d not in evaluated]
    duplicated = {d: v for d, v in sorted(evaluated.items()) if len(v) > 1}
    outside = sorted(d for d in evaluated if d not in year_set)
    if duplicated:
        problems.append(f"{len(duplicated)} days evaluated by more than one run")
    if outside:
        problems.append(f"{len(outside)} evaluated days outside {year}")

    out_of_year_baseline = {d: h for d, h in sorted(seen.items()) if d < days[0]}
    censoring = {}
    for name, record, spec in accepted:
        buckets = (record.get("event_accounting") or {}).get("buckets", {})
        censoring[spec["month"]] = {
            "run": name, "window_end_day": spec["eval_dates"][-1],
            "censored_on_eval_days": buckets.get("censored_on_eval_days"),
            "censored_on_baseline_days": buckets.get("censored_on_baseline_days"),
        }
    complete = not missing and not problems and not rejected
    verdict = {
        "kind": "gs14_completeness", "year": year, "config_hash": config_hash,
        "baseline_days": baseline_days, "status": "complete" if complete else "incomplete",
        "days_expected": len(days), "days_evaluated_once": sum(1 for d in days if len(evaluated.get(d, [])) == 1),
        "days_missing": len(missing), "missing_days": missing, "duplicated_days": duplicated,
        "runs_accepted": sorted(n for n, _, _ in accepted), "runs_rejected": rejected,
        "problems": problems,
        "pilot_days": {"rule": pilot_days.get("rule"), "seed": pilot_days.get("seed"), "days": pilots},
        "boundary": {
            "out_of_year_baseline_days": out_of_year_baseline,
            "note": f"January's {baseline_days}-day baseline lies in December {year - 1}; "
                    "these days and hashes are part of the claim",
            "censoring_by_month": dict(sorted(censoring.items())),
            "year_end": censoring.get(f"{year}-12"),
        },
        "rule": "complete only if every day of the year is evaluated by exactly one passed, spec-bound "
                "month run with one detector/config/region and one SHA-256 per source day; a missing day "
                "blocks the full-year claim",
    }
    if complete is False and verdict["days_missing"]:
        verdict["blocking"] = f"{verdict['days_missing']} of {len(days)} days have no accepted run"
    return verdict
