#!/usr/bin/env python3
"""GS-06 Q1 on YARN: write the run spec from an oracle pilot, then check the cluster result.

    # 1. on the laptop: freeze a finished oracle run into a spec for the cluster
    python3 scripts/q1_yarn_parity.py spec --run data/gold/q1_pilot/run-20261128T165328Z
    # 2. on the Dataproc master: scripts/run_q1_spark_yarn.sh (downloads, checks, uploads, submits)
    # 3. back on the laptop: compare every event and every input count with the oracle
    python3 scripts/q1_yarn_parity.py compare --run data/gold/q1_pilot/run-20261128T165328Z \\
        --events q1-yarn-events.jsonl --summary q1-yarn-summary.json --runner q1-yarn-runner.json \\
        --write-doc

`spec` refuses a run whose detector version or config hash differ from the current code (re-run
the pilot first). `compare` exits 0 only if the YARN run used the same spec, detector, config and
source snapshot, loaded the same receipts with the same per-day counts, and produced exactly the
oracle's events. Events (vessel identifiers) stay in the git-ignored run directory; --write-doc
writes the aggregate record docs/q1_spark_yarn_run.json.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.detectors import coverage_gaps as cg  # noqa: E402
from ghost_ships.detectors import q1_pilot as q1  # noqa: E402
from ghost_ships.ingest import download as dl  # noqa: E402

DOC = ROOT / "docs/q1_spark_yarn_run.json"


def _load_run(run_dir: pathlib.Path) -> dict:
    return json.loads((run_dir / "summary.json").read_text())


def make_spec(run_dir: pathlib.Path, config_path: pathlib.Path) -> dict:
    summary = _load_run(run_dir)
    params = cg._params(q1.load_thresholds(config_path))
    chash = cg.config_hash(params)
    if summary["detector_version"] != cg.DETECTOR_VERSION or summary["config_hash"] != chash:
        raise ValueError(f"run used detector {summary['detector_version']} / config {summary['config_hash']}, "
                         f"current is {cg.DETECTOR_VERSION} / {chash}: re-run q1_pilot_run.py first")
    scope, hashes = summary["scope"], summary["input"]["source_sha256"]
    if q1.source_snapshot_id(hashes) != summary["source_snapshot"]:
        raise ValueError("run summary source hashes do not match its source_snapshot")
    return {
        "oracle_run": run_dir.name, "eval_date": scope["eval_date"], "baseline_dates": scope["baseline_dates"],
        "available_days": scope["available_days"], "region": scope["region"],
        "source_sha256": hashes, "source_snapshot": summary["source_snapshot"],
        "files": {d: {"name": dl.file_name(d), "sha256": h, "url": dl.BASE_URL + dl.file_name(d)}
                  for d, h in sorted(hashes.items())},
        "detector_version": cg.DETECTOR_VERSION, "config_hash": chash, "config": params,
        "oracle": {"receipts_loaded": summary["receipts_loaded"], "events_total": summary["events_total"]},
    }


def _events(path: pathlib.Path) -> list:
    return sorted((json.loads(l) for l in path.read_text().splitlines() if l.strip()), key=cg.event_sort_key)


def _canonical_sha(events: list) -> str:
    return hashlib.sha256("".join(json.dumps(e, sort_keys=True) + "\n" for e in events).encode()).hexdigest()


def oracle_counts(summary: dict) -> dict:
    """The oracle's input counts in the shape q1_spark_input reports them (keyed by day)."""
    inp = summary["input"]
    return {"days": {name[4:14]: dict(v) for name, v in sorted(inp["files"].items())},
            **{k: inp[k] for k in ("focal_vessels", "rows_invalid_mmsi", "rows_invalid_time",
                                   "rows_outside_source_date")}}


def compare(run_dir: pathlib.Path, events_path, summary_path, runner_path) -> dict:
    oracle = _load_run(run_dir)
    yarn = json.loads(pathlib.Path(summary_path).read_text())
    runner = json.loads(pathlib.Path(runner_path).read_text())
    want, got = _events(run_dir / "events.jsonl"), _events(pathlib.Path(events_path))
    key = lambda e: e["event_id"] or e["alert_id"]
    got_by, want_by = {key(e): e for e in got}, {key(e): e for e in want}
    only_oracle = sorted(set(want_by) - set(got_by))
    only_yarn = sorted(set(got_by) - set(want_by))
    differ = sorted(k for k in set(want_by) & set(got_by) if want_by[k] != got_by[k])
    spec_file = run_dir / "q1_spec.json"
    checks = {
        "same_detector": yarn["detector_version"] == oracle["detector_version"],
        "same_config": yarn["config_hash"] == oracle["config_hash"],
        "same_source_snapshot": yarn["source_snapshot"] == oracle["source_snapshot"] == runner["source_snapshot"],
        "same_spec": spec_file.exists() and yarn["spec_sha256"] == runner["spec_sha256"]
                     == hashlib.sha256(spec_file.read_bytes()).hexdigest(),
        "sources_verified": sorted(runner["days"]) == sorted(oracle["input"]["source_sha256"]) and all(
            runner["days"][d]["sha256"] == oracle["input"]["source_sha256"][d] for d in runner["days"]),
        "same_receipts": yarn["receipts"] == oracle["receipts_loaded"],
        "same_input_counts": yarn["stats"] == oracle_counts(oracle),
        "event_count_recorded": yarn["events_total"] == len(got),
        "identical_events": got == want,
    }
    reg = oracle["scope"]["region"]
    region = q1.Region(reg["name"], reg["south"], reg["west"], reg["north"], reg["east"], reg["margin_km"])
    return {
        "scope": "GS-06 Q1 pilot re-run on Spark/YARN from raw daily files on HDFS, compared with the oracle",
        "oracle_run": run_dir.name, "ok": all(checks.values()), "checks": checks,
        "application_id": yarn["application_id"], "master": yarn["master"], "deploy_mode": yarn["deploy_mode"],
        "spark_version": yarn["spark_version"], "python": yarn["python"], "executors": yarn["executors"],
        "input_partitions": yarn["input"]["input_partitions"], "shuffle_partitions": yarn["shuffle_partitions"],
        "hdfs_root": runner["hdfs_root"], "source_days": runner["days"],
        "detector_version": yarn["detector_version"], "config_hash": yarn["config_hash"],
        "source_snapshot": yarn["source_snapshot"],
        "receipts": {"oracle": oracle["receipts_loaded"], "yarn": yarn["receipts"]},
        "input_counts": yarn["stats"],
        "events": {"oracle": len(want), "yarn": len(got), "only_in_oracle": len(only_oracle),
                   "only_in_yarn": len(only_yarn), "field_differences": len(differ),
                   "events_sha256": _canonical_sha(got)},
        "events_by_status_coverage": yarn["events_by_status_coverage"],
        "yarn_final_by_coverage_in_study": q1.summarize(got, region, oracle["scope"]["eval_date"])["final_by_coverage"],
        "seconds": yarn["seconds"],
    }


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("spec", help="write RUN/q1_spec.json from a finished oracle run")
    s.add_argument("--run", required=True)
    s.add_argument("--config", default=str(ROOT / "configs/config.yaml"))
    c = sub.add_parser("compare", help="check a fetched YARN result against the oracle run")
    c.add_argument("--run", required=True)
    c.add_argument("--events", required=True)
    c.add_argument("--summary", required=True)
    c.add_argument("--runner", required=True)
    c.add_argument("--write-doc", action="store_true", help=f"write {DOC.relative_to(ROOT)}")
    args = ap.parse_args(argv)
    run_dir = pathlib.Path(args.run)

    if args.cmd == "spec":
        spec = make_spec(run_dir, pathlib.Path(args.config))
        out = run_dir / "q1_spec.json"
        if out.exists() and out.read_text() != json.dumps(spec, indent=2, sort_keys=True) + "\n":
            print(f"{out} exists with different content; refusing to overwrite", file=sys.stderr)
            return 2
        out.write_text(json.dumps(spec, indent=2, sort_keys=True) + "\n")
        print(f"wrote {out}\n  sha256 {hashlib.sha256(out.read_bytes()).hexdigest()}\n  "
              f"{spec['eval_date']} + baseline {', '.join(spec['baseline_dates'])}; oracle "
              f"{spec['oracle']['receipts_loaded']:,} receipts, {spec['oracle']['events_total']:,} events")
        return 0

    report = compare(run_dir, args.events, args.summary, args.runner)
    (run_dir / "yarn_events.jsonl").write_text(pathlib.Path(args.events).read_text())  # git-ignored
    (run_dir / "yarn_parity.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    if args.write_doc:
        if not report["ok"]:
            print("not writing the doc: the YARN run does not match the oracle", file=sys.stderr)
        else:
            DOC.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
