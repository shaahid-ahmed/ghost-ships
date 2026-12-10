#!/usr/bin/env python3
"""GS-06 Q1 for a whole evaluation month on Spark/YARN: template, prepare, report.

    # 1. laptop: freeze the month, region, thresholds and detector version
    python3 scripts/q1_month.py template --month 2024-02
    # 2. Dataproc master (with ghost_ships.zip and the template): download, hash, cross-check, spec
    python3 q1_month.py prepare --template q1_month_template.json --known q1_spec.json --out q1_month_spec.json
    #    then: bash run_q1_spark_yarn.sh --root hdfs://.../run-UNIQUE --spec q1_month_spec.json
    # 3. laptop: check the cluster run and write the aggregate month record
    python3 scripts/q1_month.py report --spec q1_month_spec.json --events q1-yarn-events.jsonl \\
        --summary q1-yarn-summary.json --runner q1-yarn-runner.json --write-doc

Evaluation days are every day of the month; baseline days are the ``coverage_baseline_days`` days
before it (the detector looks up to four whole weeks back from each evaluation day). Selection is
q1_pilot.load_receipts_window: focal vessels are those with a core position on any evaluation day.

Provenance: these days were not fetched through the GS-02 ingest, so ``prepare`` records the
SHA-256 of each file as downloaded from NOAA on the cluster (size checked against Content-Length,
``zstd -t``) and cross-checks every day that also appears in an earlier validated spec (``--known``).
The Spark job then binds the bytes it parses to these hashes. ``report`` exits 0 only if the run used
this spec, every consumed hash matches (before and after), inputs were on HDFS, the runner's record is
consistent, every event carries this config and source snapshot, and the status table recomputed
from the events matches; only then does --write-doc write docs/q1_month_run.json (no identifiers).
"""
from __future__ import annotations

import argparse
import calendar
from collections import Counter
import datetime as dt
import hashlib
import json
import os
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
USER_AGENT = "ghost-ships-q1-month/0.1 (CS-GY 6513 coursework)"


def month_days(month: str) -> list[str]:
    y, m = map(int, month.split("-"))
    return [f"{y:04d}-{m:02d}-{d:02d}" for d in range(1, calendar.monthrange(y, m)[1] + 1)]


def make_template(month: str, cfg: dict, region: str = "ny_bight", margin_km: float = 10.0) -> dict:
    p = cg._params(cfg)
    evals = month_days(month)
    first = dt.date.fromisoformat(evals[0])
    n = int(p["coverage_baseline_days"])
    baseline = [(first - dt.timedelta(days=k)).isoformat() for k in range(n, 0, -1)]
    days = baseline + evals
    return {"kind": "q1_month_template", "month": month, "eval_dates": evals, "baseline_dates": baseline,
            "available_days": days, "region": dict(name=region, **q1.REGIONS[region], margin_km=margin_km),
            "files": {d: {"name": dl.file_name(d), "url": dl.BASE_URL + dl.file_name(d)} for d in days},
            "detector_version": cg.DETECTOR_VERSION, "config": p, "config_hash": cg.config_hash(p)}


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


def report(spec_path, events_path, summary_path, runner_path, *, allow_local: bool = False) -> dict:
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
    return {
        "scope": f"GS-06 Q1 on Spark/YARN for {spec['month']}: every evaluation day of the month, one region",
        "ok": all(checks.values()), "allow_local": allow_local, "checks": checks,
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
        "in_study": month_summary(events, region, spec["eval_dates"]),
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
    r = sub.add_parser("report")
    for name in ("--spec", "--events", "--summary", "--runner"):
        r.add_argument(name, required=True)
    r.add_argument("--write-doc", action="store_true")
    args = ap.parse_args(argv)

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
    rep = report(args.spec, args.events, args.summary, args.runner)
    if args.write_doc:
        if rep["ok"]:
            DOC.write_text(json.dumps(rep, indent=2, sort_keys=True) + "\n")
        else:
            print("not writing the doc: a check failed", file=sys.stderr)
    print(json.dumps({k: rep[k] for k in ("ok", "checks", "application_id", "events_total", "in_study")},
                     indent=2, sort_keys=True))
    return 0 if rep["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
