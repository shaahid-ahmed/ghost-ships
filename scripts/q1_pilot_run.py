#!/usr/bin/env python3
"""GS-06 bounded real-data run: one evaluation day, one region, raw daily files (no lake yet).

    python3 scripts/q1_pilot_run.py                       # 2024-02-05, New York Bight
    python3 scripts/q1_pilot_run.py --write-doc           # also write docs/q1_pilot_summary.json

Needs the evaluation day and the same weekday 1..4 weeks earlier in data/raw, fetched and
checksummed with scripts/ingest.py. Each file is re-verified (size, SHA-256, full decode) before
use; an unverified baseline day becomes an ingestion hole, so affected gaps are `unknown`.
Event rows (with vessel identifiers) go to the git-ignored data/gold/q1_pilot/<run>/.
The optional committed summary is aggregate counts only.
"""
from __future__ import annotations

import argparse
import datetime
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.detectors import q1_pilot as q1  # noqa: E402
from ghost_ships.ingest import download as dl  # noqa: E402


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--eval-date", default="2024-02-05")
    ap.add_argument("--region", default="ny_bight", choices=sorted(q1.REGIONS))
    ap.add_argument("--raw-dir", default=str(ROOT / "data/raw"))
    ap.add_argument("--out", default=str(ROOT / "data/gold/q1_pilot"))
    ap.add_argument("--write-doc", action="store_true", help="write aggregate docs/q1_pilot_summary.json")
    ap.add_argument("--from-run", metavar="RUN_DIR",
                    help="re-summarise a finished run's events.jsonl without re-reading raw files")
    args = ap.parse_args(argv)

    cfg = q1.load_thresholds(ROOT / "configs/config.yaml")
    if args.from_run:
        run_dir = pathlib.Path(args.from_run)
        summary = json.loads((run_dir / "summary.json").read_text())
        events = [json.loads(l) for l in (run_dir / "events.jsonl").read_text().splitlines() if l.strip()]
        reg = summary["scope"]["region"]
        region = q1.Region(reg["name"], reg["south"], reg["west"], reg["north"], reg["east"], reg["margin_km"])
        previous = summary["in_study"]
        summary["in_study"] = q1.summarize(events, region, summary["scope"]["eval_date"])
        if "other_day" in previous.get("excluded", {}):  # events.jsonl keeps only the evaluation day
            summary["in_study"]["excluded"]["other_day"] = previous["excluded"]["other_day"]
            summary["in_study"]["excluded"] = dict(sorted(summary["in_study"]["excluded"].items()))
        out = run_dir / "summary.resummarized.json"  # the original run summary is left untouched
        out.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
        print(json.dumps(summary["in_study"], indent=2))
        if args.write_doc:
            doc = {k: v for k, v in summary.items() if k != "run_dir"}
            (ROOT / "docs/q1_pilot_summary.json").write_text(json.dumps(doc, indent=2, sort_keys=True) + "\n")
            print("wrote docs/q1_pilot_summary.json (aggregate only)")
        return 0
    eval_day = datetime.date.fromisoformat(args.eval_date)
    weeks = int(cfg["coverage_baseline_days"]) // 7
    baseline = [(eval_day - datetime.timedelta(weeks=k)).isoformat() for k in range(weeks, 0, -1)]
    dates = baseline + [eval_day.isoformat()]
    raw = pathlib.Path(args.raw_dir)
    print(f"verifying {len(dates)} source files (size, SHA-256, full decode)...", flush=True)
    rep = dl.reconcile(dates, dl.read_manifest(raw / "_manifest.jsonl"), raw_dir=raw)
    available = set(rep["complete"])
    for d in rep["failed"] + rep["missing"]:
        print(f"  not verified: {d} ({rep['errors'].get(d, 'missing')}) -> treated as an ingestion hole")
    if eval_day.isoformat() not in available:
        print("evaluation day is not verified; nothing run", file=sys.stderr)
        return 1
    region = q1.Region(args.region, margin_km=float(cfg["coverage_radius_km"]), **q1.REGIONS[args.region])
    print(f"running Q1 on {eval_day} in {args.region} with baseline {', '.join(baseline)}...", flush=True)
    summary = q1.run(raw / dl.file_name(eval_day.isoformat()),
                     [raw / dl.file_name(d) for d in baseline if d in available],
                     region, cfg, available_days=available, out_root=args.out)
    print(json.dumps({k: summary[k] for k in ("receipts_loaded", "events_total", "in_study", "runtime_seconds")},
                     indent=2))
    print(f"events (with vessel IDs, git-ignored): {summary['run_dir']}/events.jsonl")
    if args.write_doc:
        doc = {k: v for k, v in summary.items() if k != "run_dir"}
        doc["input"]["files"] = {name: v for name, v in doc["input"]["files"].items()}
        (ROOT / "docs/q1_pilot_summary.json").write_text(json.dumps(doc, indent=2, sort_keys=True) + "\n")
        print("wrote docs/q1_pilot_summary.json (aggregate only)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
