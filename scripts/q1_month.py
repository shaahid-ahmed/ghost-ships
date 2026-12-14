#!/usr/bin/env python3
"""GS-06 Q1 for a whole evaluation month on Spark/YARN: template, prepare, report.

    # 1. laptop: freeze the month, region, thresholds and detector version
    python3 scripts/q1_month.py template --month 2024-02
    # 2. Dataproc master (with ghost_ships.zip and the template): download, hash, cross-check, spec
    python3 q1_month.py prepare --template q1_month_template.json --known q1_spec.json --out q1_month_spec.json
    #    then: bash run_q1_spark_yarn.sh --root hdfs://.../run-UNIQUE --spec q1_month_spec.json
    # 3. laptop: check the cluster run and write the aggregate month record
    python3 scripts/q1_month.py report --spec q1_month_spec.json --events q1-yarn-events.jsonl \\
        --summary q1-yarn-summary.json --runner q1-yarn-runner.json \\
        --pilot-run data/gold/q1_pilot/<oracle run> --write-doc

Evaluation days are every day of the month; baseline days are the ``coverage_baseline_days`` days
before it (the detector looks up to four whole weeks back from each evaluation day). Selection is
q1_pilot.load_receipts_window: focal vessels are those with a core position on any evaluation day.

Provenance: these days were not fetched through the GS-02 ingest, so ``prepare`` records the
SHA-256 of each file as downloaded from NOAA on the cluster (size checked against Content-Length,
``zstd -t``) and cross-checks every day that also appears in an earlier validated spec (``--known``).
The Spark job then binds the bytes it parses to these hashes. ``report`` needs both
``--application-status`` (a saved ``yarn application -status``) and ``--pilot-run`` (an earlier
one-day oracle run); without either it is ``incomplete`` (exit 3), never passed. It passes (exit 0)
only if the run used this spec, every consumed hash matches (before and after), inputs were on HDFS,
it was the YARN application in the runner's log and YARN reports it SUCCEEDED, the runner's record is
consistent, every event carries this config and source snapshot and lands in one accounting bucket,
the status table recomputed from the events matches, and every gap the pilot counted on its day is
reproduced identically while every extra gap there ran past the pilot's window end. Only then does
--write-doc write docs/q1_month_run_<month>.json (no identifiers) and the exact spec beside it,
once: never over an existing record, never into a file holding another month, and never for the month
docs/q1_month_run.json already records (the reviewed February record, kept as it is).

Threshold re-run (PO release on #11, 2026-12-14; U2 sub-threshold controls): ``respec`` derives a
spec from a reviewed month spec with only ``dark_gap_min_minutes`` changed (same files and hashes,
nothing downloaded); the runner's ``--reuse-raw`` reads that month's HDFS raw in place; and
``report --record-out R --spec-out S`` writes a new, write-once record labelled
``record_kind: threshold_rerun`` plus the exact spec. It never writes docs/q1_month_run.json or the
reviewed spec, and GS-14 refuses such a record.
"""
from __future__ import annotations

import argparse
import calendar
from collections import Counter
import datetime as dt
import hashlib
import json
import os
import re
import pathlib
import shutil
import statistics
import subprocess
import sys
import time
import urllib.request

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parent
if (ROOT / "src" / "ghost_ships").is_dir():
    sys.path.insert(0, str(ROOT / "src"))
elif (HERE / "ghost_ships.zip").is_file():  # on the cluster, next to the packaged project
    sys.path.insert(0, str(HERE / "ghost_ships.zip"))
from ghost_ships.detectors import coverage_gaps as cg  # noqa: E402
from ghost_ships.detectors import q1_pilot as q1  # noqa: E402
from ghost_ships.ingest import download as dl  # noqa: E402

DOC = ROOT / "docs/q1_month_run.json"
APPLICATION_ID = re.compile(r"application_\d+_\d+")
MODES = ("yarn_month", "local_synthetic")
REQUIRED_EVIDENCE = ("application_status", "pilot_run")
RUNNER_REPORTED = ("application_id", "master", "executors", "seconds", "per_day rows_read/rows_kept",
                   "yarn_application_report")
USER_AGENT = "ghost-ships-q1-month/0.1 (CS-GY 6513 coursework)"


def month_days(month: str) -> list[str]:
    y, m = map(int, month.split("-"))
    return [f"{y:04d}-{m:02d}-{d:02d}" for d in range(1, calendar.monthrange(y, m)[1] + 1)]


MONTH = re.compile(r"2024-(0[1-9]|1[0-2])")


def expected_days(month: str, baseline_days: int) -> tuple[list[str], list[str]]:
    """(baseline, evaluation) days of a 2024 month; the baseline is the ``baseline_days`` before it."""
    if not isinstance(month, str) or not MONTH.fullmatch(month):
        raise ValueError(f"evaluation month must be a literal 2024-MM, not {month!r}")
    evals = month_days(month)
    first = dt.date.fromisoformat(evals[0])
    baseline = [(first - dt.timedelta(days=k)).isoformat() for k in range(baseline_days, 0, -1)]
    return baseline, evals


def make_template(month: str, cfg: dict, region: str = "ny_bight", margin_km: float = 10.0) -> dict:
    p = cg._params(cfg)
    baseline, evals = expected_days(month, int(p["coverage_baseline_days"]))
    days = baseline + evals
    return {"kind": "q1_month_template", "month": month, "eval_dates": evals, "baseline_dates": baseline,
            "available_days": days, "region": dict(name=region, **q1.REGIONS[region], margin_km=margin_km),
            "files": {d: {"name": dl.file_name(d), "url": dl.file_url(d)} for d in days},
            "detector_version": cg.DETECTOR_VERSION, "config": p, "config_hash": cg.config_hash(p)}


def respec(spec_bytes: bytes, *, dark_gap_min_minutes: int, spec_file: str) -> dict:
    """A month spec identical to a reviewed one except ``dark_gap_min_minutes`` (PO release on #11).

    Same days, files, SHA-256s, snapshot, region and detector; only the config and its hash change.
    The reviewed spec must still match its own config hash and snapshot, and its days and files must
    be exactly what ``make_template`` derives. Only a lower threshold is accepted (a sub-threshold
    control), and only from the committed ``docs/q1_month_spec_<month>.json`` whose SHA-256 is the
    passed month record's ``receipt.spec_sha256``. Nothing is downloaded: every day is "known" because it
    is byte-for-byte the reviewed spec's day, which ``provenance.derived_from`` names.
    """
    spec = json.loads(spec_bytes)
    if spec.get("kind") != "q1_month_spec":
        raise ValueError("not a q1_month_spec")
    params = cg._params(spec["config"])
    if cg.config_hash(params) != spec.get("config_hash"):
        raise ValueError("reviewed spec config does not match its config_hash")
    if q1.source_snapshot_id(spec["source_sha256"]) != spec.get("source_snapshot"):
        raise ValueError("reviewed spec source_snapshot does not match its hashes")
    check_template_days(spec)
    if sorted(spec["source_sha256"]) != sorted(spec["files"]) or any(
            spec["files"][d].get("sha256") != h for d, h in spec["source_sha256"].items()):
        raise ValueError("reviewed spec files and source_sha256 disagree")
    m = dark_gap_min_minutes
    if isinstance(m, bool) or not isinstance(m, int) or m < 1:
        raise ValueError("dark_gap_min_minutes must be a positive integer")
    if m >= params["dark_gap_min_minutes"]:
        raise ValueError(f"dark_gap_min_minutes {m} is not below the reviewed default "
                         f"{params['dark_gap_min_minutes']}: only a sub-threshold control is released (#11)")
    # Checked before anything is written or spent (#113 review): the source must be the committed
    # reviewed spec of the month, bound to its passed month record, not any q1_month_spec.
    name = f"docs/q1_month_spec_{spec['month']}.json"
    if spec_file != name:
        raise ValueError(f"respec derives only from the committed reviewed spec {name}, not {spec_file!r}")
    try:
        committed = (ROOT / name).read_bytes()
        record = json.loads(pathlib.Path(DOC).read_text())
    except (OSError, ValueError) as exc:
        raise ValueError(f"cannot read the reviewed spec or month record: {exc}") from exc
    if committed != spec_bytes:
        raise ValueError(f"the spec given is not byte-identical to the committed {name}")
    if (record.get("month") != spec["month"] or record.get("status") != "passed"
            or (record.get("receipt") or {}).get("spec_sha256") != hashlib.sha256(spec_bytes).hexdigest()):
        raise ValueError(f"{name} is not the spec of the reviewed, passed month record {pathlib.Path(DOC).name}")
    new_params = dict(params, dark_gap_min_minutes=m)
    out = json.loads(spec_bytes)
    out.update(config=new_params, config_hash=cg.config_hash(new_params), provenance={
        "method": "derived from a reviewed month spec: same files and SHA-256s, only dark_gap_min_minutes "
                  "changed; nothing downloaded (PO release on #11)",
        "derived_from": {"spec_file": spec_file, "spec_sha256": hashlib.sha256(spec_bytes).hexdigest(),
                         "config_hash": spec["config_hash"],
                         "dark_gap_min_minutes": params["dark_gap_min_minutes"]},
        "downloaded": [], "reused_local": [], "known_days_matched": sorted(spec["source_sha256"])})
    return out


def write_rerun_record(rep: dict, spec_path, record_out, spec_out) -> str | None:
    """Write a threshold re-run's record and its exact spec, once; return a refusal reason or None.

    Only for a spec made by ``respec``; never over docs/q1_month_run.json or the reviewed month spec;
    never when a check failed. The record is labelled so GS-14 refuses it.
    """
    spec_bytes = pathlib.Path(spec_path).read_bytes()
    derived = (json.loads(spec_bytes).get("provenance") or {}).get("derived_from")
    if not derived:
        return "--record-out is only for a spec made by `respec` (a threshold re-run)"
    rec, out = pathlib.Path(record_out).resolve(), pathlib.Path(spec_out).resolve()
    reviewed = {DOC.resolve(), (ROOT / f"docs/q1_month_spec_{rep['month']}.json").resolve(),
                (ROOT / derived["spec_file"]).resolve()}
    if rec == out:
        return "--record-out and --spec-out must differ"
    if rec in reviewed or out in reviewed:
        return "refusing to write over the reviewed month record or spec"
    if rec.exists() or out.exists():
        return "refusing to overwrite an existing record or spec"
    problem = _not_derived_from_reviewed(json.loads(spec_bytes), derived, rep["month"])
    if problem:
        return problem
    # Inside docs/, only the canonical re-run names (#113 review): nothing else there can be the target.
    docs, m = (ROOT / "docs").resolve(), (json.loads(spec_bytes).get("config") or {}).get("dark_gap_min_minutes")
    for path, want in ((rec, docs / f"q1_month_run_{rep['month']}_dark_gap_{m}.json"),
                       (out, docs / f"q1_month_spec_{rep['month']}_dark_gap_{m}.json")):
        if docs in path.parents and path != want:
            return f"inside docs/ a re-run writes only {want.relative_to(ROOT.resolve())}, not {path.name}"
    if rep["status"] not in ("passed", "incomplete") or not all(rep["checks"].values()):
        return f"not writing: status {rep['status']}, a check failed"
    record = dict(rep, record_kind="threshold_rerun", gs14_month=False, derived_from=derived,
                  receipt=dict(rep["receipt"], spec_file=os.path.relpath(out, ROOT.resolve())))
    text = json.dumps(record, indent=2, sort_keys=True) + "\n"
    created = []  # the spec and the record land together or not at all (#113 review)
    try:
        with open(out, "xb") as f:
            created.append(out)
            f.write(spec_bytes)
        with open(rec, "x") as f:
            created.append(rec)
            f.write(text)
    except BaseException:
        for path in created:
            path.unlink(missing_ok=True)
        raise
    return None


MONTH_RE = re.compile(r"\d{4}-(0[1-9]|1[0-2])")


def month_record_path(month: str) -> pathlib.Path:
    """The one record file a month's GS-14 run may write: docs/q1_month_run_<month>.json."""
    return ROOT / f"docs/q1_month_run_{month}.json"


def write_month_doc(rep: dict, spec_path) -> str | None:
    """``report --write-doc``: write a passed month's record and its exact spec, once; return a refusal or None.

    PO review on #113 (2026-12-14): every month used to go to the single file docs/q1_month_run.json, so a
    March report would have replaced the reviewed February record. Now each month writes
    docs/q1_month_run_<month>.json and docs/q1_month_spec_<month>.json, never over an existing record,
    never into a file that holds another month, and never for the month docs/q1_month_run.json already
    records (that file stays the reviewed February record). Spec and record land together or not at all.
    """
    if not rep.get("ok"):
        return f"not writing the doc: status {rep.get('status')}"
    month = rep.get("month")
    if not isinstance(month, str) or not MONTH_RE.fullmatch(month):
        return f"not writing the doc: bad month {month!r}"
    if DOC.exists():
        try:
            reviewed_month = json.loads(DOC.read_text()).get("month")
        except (OSError, ValueError, AttributeError):
            return f"not writing the doc: cannot read the reviewed record {DOC.name}"
        if reviewed_month == month:
            return (f"month {month} already has its reviewed record {DOC.name}; "
                    "refusing to replace it (#113 review)")
    rec = month_record_path(month)
    spec_name = f"docs/q1_month_spec_{month}.json"
    if (rep.get("receipt") or {}).get("spec_file") != spec_name:
        return f"not writing the doc: the receipt does not name {spec_name}"
    out = ROOT / spec_name
    if rec.exists():
        try:
            held = json.loads(rec.read_text()).get("month")
        except (OSError, ValueError, AttributeError):
            held = month
        if held != month:
            return f"{rec.name} holds month {held!r}, not {month}; refusing to write there"
        return f"refusing to overwrite the existing record {rec.name}"
    spec_bytes = pathlib.Path(spec_path).read_bytes()
    if out.exists() and out.read_bytes() != spec_bytes:
        return f"{spec_name} already exists with different bytes; refusing to overwrite it"
    text = json.dumps(rep, indent=2, sort_keys=True) + "\n"
    created = []
    try:
        if not out.exists():
            with open(out, "xb") as f:
                created.append(out)
                f.write(spec_bytes)
        with open(rec, "x") as f:
            created.append(rec)
            f.write(text)
    except BaseException:
        for path in created:
            path.unlink(missing_ok=True)
        raise
    return None


def _not_derived_from_reviewed(spec: dict, derived: dict, month: str) -> str | None:
    """Refuse a 'derived' spec unless it is the committed reviewed month spec with only the threshold changed.

    The reviewed spec must be ``docs/q1_month_spec_<month>.json`` as committed (same SHA-256 as
    ``derived_from`` names), and the derived spec must equal it except ``config`` (only
    ``dark_gap_min_minutes`` changed), ``config_hash`` (that config's hash) and ``provenance``.
    """
    name = f"docs/q1_month_spec_{month}.json"
    if derived.get("spec_file") != name:
        return f"not derived from the reviewed spec: derived_from names {derived.get('spec_file')!r}, not {name}"
    try:
        reviewed_bytes = (ROOT / name).read_bytes()
        reviewed = json.loads(reviewed_bytes)
    except (OSError, ValueError) as exc:
        return f"the reviewed spec {name} cannot be read: {exc}"
    if hashlib.sha256(reviewed_bytes).hexdigest() != derived.get("spec_sha256"):
        return f"derived_from.spec_sha256 is not the reviewed spec's SHA-256 ({name})"
    if derived.get("config_hash") != reviewed.get("config_hash"):
        return "derived_from.config_hash is not the reviewed spec's"
    same = set(spec) | set(reviewed)
    differing = sorted(k for k in same - {"config", "config_hash", "provenance"} if spec.get(k) != reviewed.get(k))
    if differing:
        return f"differs from the reviewed spec beyond the threshold: {differing}"
    cfg, old = spec.get("config") or {}, reviewed.get("config") or {}
    changed = sorted(k for k in set(cfg) | set(old) if cfg.get(k) != old.get(k))
    if changed != ["dark_gap_min_minutes"]:
        return f"config differs from the reviewed spec in {changed}, not only dark_gap_min_minutes"
    if spec.get("config_hash") != cg.config_hash(cg._params(cfg)):
        return "config_hash does not match the derived config (reviewed spec check)"
    return None


def check_template_days(template: dict) -> None:
    """Refuse a template whose days or files are not exactly what ``make_template`` derives.

    Days must be the 2024 evaluation month and its baseline (the ingest contract allows only
    2023-12-04..2023-12-31 before 2024), one file entry per day, each with the ingest name and URL.
    Nothing is rewritten: a bad template is an error.
    """
    baseline, evals = expected_days(template.get("month"), int(template["config"]["coverage_baseline_days"]))
    if template.get("eval_dates") != evals:
        raise ValueError(f"template eval_dates are not the days of {template['month']}")
    if template.get("baseline_dates") != baseline:
        raise ValueError("template baseline_dates are not the coverage_baseline_days before the month")
    if template.get("available_days") != baseline + evals:
        raise ValueError("template available_days are not baseline + evaluation days")
    for day in baseline + evals:
        dl.file_name(day)  # raises for any day outside the ingest contract
    files = template.get("files") or {}
    missing = sorted(set(baseline + evals) - set(files))
    extra = sorted(set(files) - set(baseline + evals), key=str)
    if missing or extra:
        raise ValueError(f"template files do not match available_days: missing {missing}, extra {extra}")
    for day in baseline + evals:
        f = files[day]
        if f.get("name") != dl.file_name(day):
            raise ValueError(f"template file for {day} is named {f.get('name')!r}, not {dl.file_name(day)!r}")
        if f.get("url") != dl.file_url(day):
            raise ValueError(f"template URL for {day} is {f.get('url')!r}, not {dl.file_url(day)!r}")


def _download(url: str, dest: pathlib.Path, opener, retries: int = 3) -> None:
    """Atomic download with a Content-Length check; never replaces an existing file."""
    last = None
    for attempt in range(retries):
        part = dest.with_name(dest.name + ".part")
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with opener(req, timeout=600) as resp, open(part, "wb") as out:
                expected = resp.headers.get("Content-Length")
                got = 0
                while block := resp.read(1 << 20):
                    out.write(block)
                    got += len(block)
            if expected is None or int(expected) != got:
                raise OSError(f"{dest.name}: got {got} bytes, server said {expected}")
            os.link(part, dest)
            return
        except OSError as exc:
            last = exc
            time.sleep(2 * (attempt + 1))
        finally:
            part.unlink(missing_ok=True)
    raise OSError(f"{dest.name}: download failed after {retries} attempts: {last}")


def _sha256(path: pathlib.Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while block := fh.read(1 << 20):
            h.update(block)
    return h.hexdigest()


def prepare(template: dict, workdir: pathlib.Path, *, known: list[dict] = (), opener=urllib.request.urlopen,
            test_zstd: bool = True) -> dict:
    """Download (or reuse) every day, hash it, test it, cross-check known hashes, return the spec."""
    if template.get("kind") != "q1_month_template":
        raise ValueError("not a q1_month template")
    if cg.config_hash(cg._params(template["config"])) != template["config_hash"]:
        raise ValueError("template config does not match its config_hash")
    check_template_days(template)  # before any disk or network work
    known_hashes = {}
    for spec in known:
        for d, h in spec["source_sha256"].items():
            if known_hashes.setdefault(d, h) != h:
                raise ValueError(f"known specs disagree about {d}")
    missing = [f for f in template["files"].values() if not (workdir / f["name"]).exists()]
    free = shutil.disk_usage(workdir).free
    if free < 260_000_000 * len(missing) + (1 << 30):
        raise OSError(f"not enough free disk for {len(missing)} downloads ({free} bytes free)")
    hashes, files, downloaded, reused = {}, {}, [], []
    for day, f in sorted(template["files"].items()):
        path = workdir / f["name"]
        if path.exists():
            reused.append(day)
        else:
            print(f"downloading {f['name']}...", flush=True)
            _download(f["url"], path, opener)
            downloaded.append(day)
        if test_zstd and subprocess.run(["zstd", "-q", "-t", str(path)]).returncode != 0:
            raise ValueError(f"{f['name']}: zstd integrity test failed")
        hashes[day] = _sha256(path)
        if day in known_hashes and known_hashes[day] != hashes[day]:
            raise ValueError(f"{f['name']}: SHA-256 differs from the earlier validated spec")
        files[day] = {**f, "sha256": hashes[day], "bytes": path.stat().st_size}
    matched = sorted(d for d in hashes if d in known_hashes)
    spec = {k: v for k, v in template.items() if k not in ("kind", "files")}
    spec.update(kind="q1_month_spec", files=files, source_sha256=hashes,
                source_snapshot=q1.source_snapshot_id(hashes),
                provenance={"method": "SHA-256 of each file as downloaded from NOAA on the cluster; size checked "
                                      "against Content-Length; zstd -t; not fetched through the GS-02 ingest",
                            "downloaded": downloaded, "reused_local": reused,
                            "known_days_matched": matched})
    return spec


def counted(events: list[dict], region, day: str) -> list[dict]:
    """The events q1_pilot.summarize counts for one evaluation day (both endpoints in the core box)."""
    out = []
    for e in events:
        if e["status"] != "final" or e["event_date"] != day or e["geometry"] is None:
            continue
        if all(region.in_core(lat, lon) for lon, lat in e["geometry"]["coordinates"]):
            out.append(e)
    return out


def month_summary(events: list[dict], region, eval_days: list[str]) -> dict:
    """Aggregate of q1_pilot.summarize over every evaluation day, plus a per-day table."""
    per_day, totals, reasons, excluded = {}, Counter(), Counter(), Counter()
    censored = 0
    mine = []
    for day in eval_days:
        s = q1.summarize(events, region, day)
        rows = counted(events, region, day)
        if Counter(e["coverage_status"] for e in rows) != Counter(s["final_by_coverage"]):
            raise ValueError(f"{day}: counted events disagree with q1_pilot.summarize")
        mine += rows
        per_day[day] = {c: s["final_by_coverage"].get(c, 0) for c in cg.COVERAGE_STATES}
        totals.update(s["final_by_coverage"])
        reasons.update(s["unknown_reasons"])
        excluded.update({k: v for k, v in s["excluded"].items() if k != "other_day"})
        censored += s["censored_on_eval_day"]
    n = sum(totals.values())
    durations = {}
    for cov in cg.COVERAGE_STATES:
        mins = [e["evidence"]["duration_minutes"] for e in mine if e["coverage_status"] == cov]
        if mins:
            durations[cov] = {"median_minutes": round(statistics.median(mins), 1), "max_minutes": round(max(mins), 1)}
    return {"final_by_coverage": {c: totals.get(c, 0) for c in cg.COVERAGE_STATES}, "counted_gaps": n,
            "unknown_fraction": round(totals.get("unknown", 0) / n, 4) if n else None,
            "unknown_reasons": dict(sorted(reasons.items())), "excluded": dict(sorted(excluded.items())),
            "censored_on_eval_days": censored, "duration_by_coverage": durations,
            "distinct_vessels": {c: len({e["participants"][0] for e in mine if e["coverage_status"] == c})
                                 for c in cg.COVERAGE_STATES},
            "days_with_counted_gaps": sum(1 for v in per_day.values() if sum(v.values())), "per_day": per_day}


PILOT_FIELDS = ("participants", "window_start", "window_end", "event_date", "status", "coverage_status",
                "evidence", "geometry")


def pilot_day_check(month_events: list[dict], pilot_events: list[dict], region, day: str, *,
                    pilot_window_end: int, min_gap_s: float) -> dict:
    """The month run against an earlier one-day pilot of the same evaluation day.

    Every gap the pilot counted on ``day`` must appear in the month run with identical endpoints,
    status, coverage class, evidence and geometry. Every gap the month run counts there in addition
    must be one the pilot could not close: its silence runs past the pilot's window end, and the
    pilot either right-censored it or had no event because less than the gap minimum of silence
    remained before its window end. Anything else is unexplained and fails the check.
    """
    key = lambda e: (tuple(e["participants"]), e["window_start"])
    pilot_counted = {key(e): e for e in counted(pilot_events, region, day)}
    month_counted = {key(e): e for e in counted(month_events, region, day)}
    pilot_any = {}
    for e in pilot_events:
        pilot_any.setdefault(key(e), e)
    end_iso = cg._iso(pilot_window_end)
    reproduced = sum(1 for k, e in pilot_counted.items() if k in month_counted
                     and all(e[f] == month_counted[k][f] for f in PILOT_FIELDS))
    extra = Counter()
    extra_end_dates = Counter()
    for k, e in month_counted.items():
        if k in pilot_counted:
            continue
        extra_end_dates[e["window_end"][:10]] += 1
        p = pilot_any.get(k)
        start = q1.epoch(e["window_start"].replace("T", " ").rstrip("Z"))
        if e["window_end"] <= end_iso:
            extra["unexplained"] += 1
        elif p is not None and p["status"] == "censored":
            extra["pilot_right_censored"] += 1
        elif p is None and pilot_window_end - start <= min_gap_s:
            extra["pilot_had_no_event_too_close_to_its_end"] += 1
        else:
            extra["unexplained"] += 1
    return {"day": day, "pilot_window_end": end_iso, "pilot_counted": len(pilot_counted),
            "reproduced_identically": reproduced, "month_counted": len(month_counted),
            "extra_in_month": dict(sorted(extra.items())),
            "extra_end_dates": dict(sorted(extra_end_dates.items())),
            "holds": reproduced == len(pilot_counted) and not extra.get("unexplained"),
            "month_by_coverage": dict(sorted(Counter(e["coverage_status"] for e in month_counted.values()).items())),
            "pilot_by_coverage": dict(sorted(Counter(e["coverage_status"] for e in pilot_counted.values()).items()))}


def event_accounting(events: list[dict], region, eval_days: list[str]) -> dict:
    """Every event of the run in exactly one bucket, so a fraction is never read against the wrong total.

    ``counted`` is the in-study denominator (final, on an evaluation day, both endpoints in the core
    box). Events on baseline days come from vessels heard near the region before the month; they
    are produced by the same window but are not month results.
    """
    days = set(eval_days)
    buckets = Counter()
    for e in events:
        on_eval = e["event_date"] in days
        if e["status"] == "censored":
            buckets["censored_on_eval_days" if on_eval else "censored_on_baseline_days"] += 1
        elif e["status"] != "final":
            buckets["unexpected_status"] += 1
        elif not on_eval:
            buckets["final_on_baseline_days"] += 1
        elif e["geometry"] is None:
            buckets["final_eval_day_" + ("endpoint_conflict" if "endpoint_conflict" in
                                         e["evidence"].get("reasons", []) else "no_endpoint_position")] += 1
        elif not all(region.in_core(lat, lon) for lon, lat in e["geometry"]["coordinates"]):
            buckets["final_eval_day_endpoint_outside_core"] += 1
        else:
            buckets["counted"] += 1
    return {"total": len(events), "buckets": dict(sorted(buckets.items())),
            "accounted": sum(buckets.values()),
            "denominator_note": "unknown_fraction and per-day tables refer to 'counted' only"}


def yarn_application_report(text: str) -> dict:
    """The fields of a saved ``yarn application -status`` output that the report checks or records."""
    fields = {}
    for line in text.splitlines():
        key, sep, value = line.strip().partition(" : ")
        if sep:
            fields[key.strip()] = value.strip()
    out = {k: fields.get(k) for k in ("Application-Id", "Application-Type", "State", "Final-State")}
    try:
        start, finish = int(fields["Start-Time"]), int(fields["Finish-Time"])
        out["wall_seconds"] = round((finish - start) / 1000, 1)
    except (KeyError, ValueError):
        out["wall_seconds"] = None
    out["aggregate_resource_allocation"] = fields.get("Aggregate Resource Allocation")
    return out


PILOT_DAYS = ROOT / "docs/gs14_pilot_days_2024.json"


def preselected_pilot(month: str, pilot_days_path=PILOT_DAYS) -> tuple[str | None, str | None]:
    """(day, problem) for the month's preselected pilot day (PO rule, #15).

    ``problem`` is None when the day was read, ``"missing"`` when the selection file does not exist
    (evidence not available: the month is ``incomplete``), and otherwise names what is wrong with
    the file (the month is ``failed``).
    """
    path = pathlib.Path(pilot_days_path)
    if not path.exists():
        return None, "missing"
    try:
        record = json.loads(path.read_text())
    except (OSError, ValueError) as exc:
        return None, f"unreadable: {type(exc).__name__}"
    if not isinstance(record, dict) or record.get("kind") != "gs14_pilot_days":
        return None, "not a gs14_pilot_days record"
    entry = (record.get("pilots") or {}).get(month) if isinstance(record.get("pilots"), dict) else None
    day = entry.get("day") if isinstance(entry, dict) else None
    if not isinstance(day, str):
        return None, f"no pilot day listed for {month}"
    return day, None


def report(spec_path, events_path, summary_path, runner_path, *, mode: str = "yarn_month",
           pilot_run=None, application_status=None, pilot_days=PILOT_DAYS) -> dict:
    """Check a fetched month run.

    ``yarn_month`` (the default, and the only mode the CLI uses) is a claimed YARN dev-month
    acceptance: the saved ``yarn application -status`` and an earlier one-day pilot run are both
    required, and without either the status is ``incomplete``, never ``passed``. ``local_synthetic``
    is for tests: local paths and masters are allowed, evidence is optional, and the result is
    labelled ``passed_local_synthetic`` with ``ok`` false, so it can never be written as a doc.
    """
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}")
    allow_local = mode == "local_synthetic"
    sys.path.insert(0, str(HERE))
    import q1_yarn_parity as qp  # noqa: E402  (same scripts folder)

    spec_bytes = pathlib.Path(spec_path).read_bytes()
    spec = json.loads(spec_bytes)
    yarn = json.loads(pathlib.Path(summary_path).read_text())
    runner = json.loads(pathlib.Path(runner_path).read_text())
    events = qp._events(pathlib.Path(events_path))
    hashes = spec["source_sha256"]
    spec_sha = hashlib.sha256(spec_bytes).hexdigest()
    consumed = yarn.get("consumed_sources") or {}
    reg = spec["region"]
    region = q1.Region(reg["name"], reg["south"], reg["west"], reg["north"], reg["east"], reg["margin_km"])
    snapshot = q1.source_snapshot_id(hashes)
    checks = {
        "same_spec": yarn.get("spec_sha256") == spec_sha,
        "same_detector": yarn["detector_version"] == spec["detector_version"] == cg.DETECTOR_VERSION,
        "same_config": yarn["config_hash"] == spec["config_hash"] == cg.config_hash(cg._params(spec["config"])),
        "same_source_snapshot": yarn["source_snapshot"] == spec["source_snapshot"] == snapshot,
        "consumed_bytes_match_spec": sorted(consumed) == sorted(hashes) and all(
            consumed[d].get("sha256") == hashes[d] for d in hashes),
        "consumed_bytes_unchanged_during_run": bool(consumed) and yarn.get("consumed_sources_after_run") == consumed,
        "inputs_on_hdfs": allow_local or all(p.startswith("hdfs://") for p in yarn["input"]["paths"]),
        "runner_record_consistent": runner.get("spec_sha256") == spec_sha
                                    and runner.get("source_snapshot") == snapshot
                                    and qp._runner_consistent(runner, yarn, hashes),
        "known_days_cross_checked": bool(spec["provenance"]["known_days_matched"]),
        "event_count_recorded": yarn["events_total"] == len(events),
        "status_table_matches_events": yarn["events_by_status_coverage"] == qp.status_table(events),
        "events_bound_to_run": all(e["config_hash"] == spec["config_hash"] and e["source_snapshot"] == snapshot
                                   for e in events),
        "all_month_days_evaluated": yarn.get("eval_dates") == spec["eval_dates"],
    }
    app = yarn.get("application_id") or ""
    in_log = runner.get("applications_in_log") or []
    checks["ran_on_yarn"] = allow_local or (
        yarn.get("master") == "yarn" and APPLICATION_ID.fullmatch(app) is not None and in_log == [app])
    accounting = event_accounting(events, region, spec["eval_dates"])
    checks["every_event_accounted_once"] = (accounting["accounted"] == len(events)
                                            and "unexpected_status" not in accounting["buckets"])
    yarn_status = None
    if application_status is not None:
        yarn_status = yarn_application_report(pathlib.Path(application_status).read_text())
        checks["yarn_reports_succeeded"] = (yarn_status["Application-Id"] == app
                                            and yarn_status["Application-Type"] == "SPARK"
                                            and yarn_status["State"] == "FINISHED"
                                            and yarn_status["Final-State"] == "SUCCEEDED")
    pilot = None
    if pilot_run is not None:
        run = pathlib.Path(pilot_run)
        psum = json.loads((run / "summary.json").read_text())
        pday = psum["scope"]["eval_date"]
        psources = psum["input"]["source_sha256"]
        pilot = pilot_day_check(events, qp._events(run / "events.jsonl"), region, pday,
                                pilot_window_end=q1.epoch(pday + " 00:00:00") + 86400,
                                min_gap_s=cg._params(spec["config"])["dark_gap_min_minutes"] * 60)
        pilot.update(pilot_run=run.name, pilot_detector_version=psum["detector_version"],
                     same_source_bytes=all(hashes.get(d) == h for d, h in psources.items()),
                     same_detector_and_config=psum["detector_version"] == spec["detector_version"]
                     and psum["config_hash"] == spec["config_hash"])
        checks["pilot_day_reproduced"] = (pday in spec["eval_dates"] and pilot["same_source_bytes"]
                                          and pilot["same_detector_and_config"] and pilot["holds"])
        preselected, problem = preselected_pilot(spec.get("month"), pilot_days)
        pilot.update(preselected_day=preselected, preselected_problem=problem)
        checks["pilot_is_preselected"] = problem is None and pday == preselected
    missing = [] if allow_local else [name for name, value in (("application_status", application_status),
                                                               ("pilot_run", pilot_run)) if value is None]
    if not allow_local and pilot is not None and pilot["preselected_problem"] == "missing":
        missing.append("pilot_days")  # evidence not available: incomplete, not failed
    if missing:
        status = "incomplete"
    elif not all(checks.values()):
        status = "failed"
    else:
        status = "passed_local_synthetic" if allow_local else "passed"
    return {
        "scope": f"GS-06 Q1 on Spark/YARN for {spec['month']}: every evaluation day of the month, one region",
        "ok": status == "passed", "status": status, "mode": mode, "missing_evidence": missing,
        "checks": checks,
        "month": spec["month"], "region": reg, "eval_days": len(spec["eval_dates"]),
        "baseline_days": [spec["baseline_dates"][0], spec["baseline_dates"][-1]],
        "provenance": spec["provenance"], "source_snapshot": snapshot,
        "detector_version": spec["detector_version"], "config_hash": spec["config_hash"],
        "application_id": yarn["application_id"], "master": yarn["master"], "spark_version": yarn["spark_version"],
        "executors": yarn["executors"], "input_partitions": yarn["input"]["input_partitions"],
        "shuffle_partitions": yarn["shuffle_partitions"], "seconds": yarn["seconds"],
        "rows_read": sum(v["rows_read"] for v in yarn["stats"]["days"].values()),
        "receipts": yarn["receipts"], "focal_vessels": yarn["stats"]["focal_vessels"],
        "rows_invalid": {k: yarn["stats"][k] for k in ("rows_invalid_mmsi", "rows_invalid_time",
                                                     "rows_outside_source_date")},
        "events_total": len(events), "events_by_status_coverage": qp.status_table(events),
        "events_sha256": qp._canonical_sha(events),
        "in_study": (month_summary(events, region, spec["eval_dates"])
                     if checks["every_event_accounted_once"] else None),
        "pilot_day_check": pilot,
        "event_accounting": accounting,
        "yarn_application_report": yarn_status,
        "receipt": {
            "spec_sha256": spec_sha,
            "spec_file": f"docs/q1_month_spec_{spec['month']}.json",
            "per_day": {d: {"sha256": hashes[d], "bytes": consumed[d].get("bytes"),
                            "rows_read": yarn["stats"]["days"][d]["rows_read"],
                            "rows_kept": yarn["stats"]["days"][d]["rows_kept"]} for d in sorted(hashes)},
            "independently_checkable": "re-download each NOAA day in the committed spec and compare its "
                                       "SHA-256 and size; the spec's own SHA-256 is spec_sha256; the source "
                                       "snapshot is recomputable from the per-day hashes",
            "runner_reported": list(RUNNER_REPORTED),
            "runner_reported_note": "produced on the cluster by the job and runner (and, if present, a saved "
                                    "yarn application -status); this repository cannot re-execute the run",
        },
    }


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    t = sub.add_parser("template")
    t.add_argument("--month", required=True)
    t.add_argument("--region", default="ny_bight")
    t.add_argument("--config", default=str(ROOT / "configs/config.yaml"))
    t.add_argument("--out", default=None)
    p = sub.add_parser("prepare")
    p.add_argument("--template", required=True)
    p.add_argument("--known", action="append", default=[], help="earlier validated spec(s) to cross-check")
    p.add_argument("--out", required=True)
    rs = sub.add_parser("respec", help="reviewed spec with only dark_gap_min_minutes changed (#11)")
    rs.add_argument("--spec", required=True, help="reviewed month spec, e.g. docs/q1_month_spec_2024-02.json")
    rs.add_argument("--dark-gap-min-minutes", type=int, required=True)
    rs.add_argument("--out", required=True)
    r = sub.add_parser("report")
    for name in ("--spec", "--events", "--summary", "--runner"):
        r.add_argument(name, required=True)
    r.add_argument("--pilot-days", default=str(PILOT_DAYS),
                   help="preselected pilot days (PO rule, #15); the pilot must be the month's day")
    r.add_argument("--pilot-run", default=None, metavar="RUN_DIR",
                   help="required: earlier one-day oracle run of a day in this month; its counted gaps must be "
                        "reproduced (without it the result is incomplete)")
    r.add_argument("--application-status", default=None, metavar="FILE",
                   help="required: saved output of `yarn application -status <id>` for this run "
                        "(without it the result is incomplete)")
    r.add_argument("--write-doc", action="store_true",
                   help="passed run only: write docs/q1_month_run_<month>.json and its spec, once "
                        "(never docs/q1_month_run.json)")
    r.add_argument("--record-out", default=None, metavar="FILE",
                   help="threshold re-run only: new write-once record (never docs/q1_month_run.json)")
    r.add_argument("--spec-out", default=None, metavar="FILE",
                   help="with --record-out: where the exact spec is copied (never the reviewed spec)")
    args = ap.parse_args(argv)

    if args.cmd == "respec":
        out = pathlib.Path(args.out)
        if out.exists():
            print(f"{out} exists; refusing to overwrite", file=sys.stderr)
            return 2
        src = pathlib.Path(args.spec)
        try:
            spec = respec(src.read_bytes(), dark_gap_min_minutes=args.dark_gap_min_minutes,
                          spec_file=os.path.relpath(src.resolve(), ROOT.resolve()))
        except (ValueError, KeyError) as exc:
            print(f"respec refused: {exc}", file=sys.stderr)
            return 2
        with open(out, "x") as f:
            f.write(json.dumps(spec, indent=2, sort_keys=True) + "\n")
        print(f"wrote {out} sha256 {hashlib.sha256(out.read_bytes()).hexdigest()}: config_hash "
              f"{spec['config_hash']} (from {spec['provenance']['derived_from']['config_hash']}), "
              f"{len(spec['files'])} days, nothing downloaded")
        return 0
    if args.cmd == "report":
        derived = (json.loads(pathlib.Path(args.spec).read_text()).get("provenance") or {}).get("derived_from")
        if derived and args.write_doc:
            print("refusing --write-doc for a threshold re-run spec: use --record-out/--spec-out", file=sys.stderr)
            return 2
        if bool(args.record_out) != bool(args.spec_out):
            print("--record-out and --spec-out go together", file=sys.stderr)
            return 2
        if args.record_out and not derived:
            print("--record-out is only for a spec made by `respec` (a threshold re-run)", file=sys.stderr)
            return 2

    if args.cmd == "template":
        tpl = make_template(args.month, q1.load_thresholds(args.config), args.region)
        out = pathlib.Path(args.out or ROOT / f"data/gold/q1_month/q1_month_template-{args.month}.json")
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(tpl, indent=2, sort_keys=True) + "\n")
        print(f"wrote {out}: {len(tpl['eval_dates'])} evaluation days, baseline "
              f"{tpl['baseline_dates'][0]}..{tpl['baseline_dates'][-1]}, {len(tpl['files'])} files")
        return 0
    if args.cmd == "prepare":
        out = pathlib.Path(args.out)
        if out.exists():
            print(f"{out} exists; refusing to overwrite", file=sys.stderr)
            return 2
        spec = prepare(json.loads(pathlib.Path(args.template).read_text()), out.parent.resolve(),
                       known=[json.loads(pathlib.Path(k).read_text()) for k in args.known])
        out.write_text(json.dumps(spec, indent=2, sort_keys=True) + "\n")
        prov = spec["provenance"]
        print(f"wrote {out} sha256 {hashlib.sha256(out.read_bytes()).hexdigest()}: {len(spec['files'])} days "
              f"({len(prov['downloaded'])} downloaded, {len(prov['reused_local'])} reused); "
              f"{len(prov['known_days_matched'])} days matched earlier validated hashes")
        return 0
    rep = report(args.spec, args.events, args.summary, args.runner, pilot_run=args.pilot_run,
                     pilot_days=args.pilot_days,
                 application_status=args.application_status)
    if args.write_doc:
        # one file per month, written once; the exact spec beside it (#113 review)
        refusal = write_month_doc(rep, args.spec)
        if refusal:
            print(refusal, file=sys.stderr)
            if rep["ok"]:
                return 2
        else:
            print(f"wrote {os.path.relpath(month_record_path(rep['month']), ROOT)} and "
                  f"{rep['receipt']['spec_file']}", file=sys.stderr)
    if args.record_out:
        refusal = write_rerun_record(rep, args.spec, args.record_out, args.spec_out)
        if refusal:
            print(refusal, file=sys.stderr)
            return 1 if refusal.startswith("not writing") else 2
        print(f"wrote {args.record_out} (record_kind threshold_rerun, not a GS-14 month) and {args.spec_out}",
              file=sys.stderr)
    print(json.dumps({k: rep[k] for k in ("ok", "status", "missing_evidence", "checks", "application_id", "events_total", "in_study",
                                          "pilot_day_check", "event_accounting", "yarn_application_report")},
                     indent=2, sort_keys=True))
    return {"passed": 0, "incomplete": 3}.get(rep["status"], 1)


if __name__ == "__main__":
    raise SystemExit(main())
