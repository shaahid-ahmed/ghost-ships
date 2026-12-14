#!/usr/bin/env python3
"""GS-06 bounded real-data run: one evaluation day, one region, raw daily files (no lake yet).

    python3 scripts/q1_pilot_run.py                       # 2024-02-05, New York Bight
    python3 scripts/q1_pilot_run.py --write-doc           # also write docs/q1_pilot_summary_<month>.json

Needs the evaluation day and the same weekday 1..4 weeks earlier in data/raw, fetched and
checksummed with scripts/ingest.py. Each file is re-verified (size, SHA-256, full decode) before
use; an unverified baseline day becomes an ingestion hole, so affected gaps are `unknown`.
Event rows (with vessel identifiers) go to the git-ignored data/gold/q1_pilot/<run>/.
The optional committed summary is aggregate counts only. ``--write-doc`` writes
docs/q1_pilot_summary_<month>.json once and never for the month docs/q1_pilot_summary.json records:
that file stays February's reviewed pilot (2024-02-05), the U1 snapshot's trusted summary (#117 note).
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


REVIEWED_SUMMARY = "docs/q1_pilot_summary.json"


def pilot_summary_path(month: str) -> pathlib.Path:
    """The one aggregate summary a month's pilot may write: docs/q1_pilot_summary_<month>.json."""
    return ROOT / f"docs/q1_pilot_summary_{month}.json"


def write_pilot_doc(summary: dict) -> str | None:
    """--write-doc: write a pilot's aggregate summary once, to its month's own file; return a refusal or None.

    Every pilot used to go to docs/q1_pilot_summary.json, so a March pilot would have replaced
    February's reviewed pilot summary (PO note on #117). The file is opened exclusively, so one that
    appears after the check is not replaced either. ``run_dir`` (a private path) is never written.
    """
    day = (summary.get("scope") or {}).get("eval_date")
    try:
        if not isinstance(day, str) or datetime.date.fromisoformat(day).isoformat() != day:
            raise ValueError
    except ValueError:
        return f"not writing the doc: bad evaluation date {day!r}"
    month = day[:7]
    reviewed = ROOT / REVIEWED_SUMMARY
    if reviewed.exists():
        try:
            reviewed_day = json.loads(reviewed.read_text())["scope"]["eval_date"]
        except (OSError, ValueError, KeyError, TypeError):
            return f"not writing the doc: cannot read the reviewed pilot summary {REVIEWED_SUMMARY}"
        if str(reviewed_day)[:7] == month:
            return (f"month {month} already has its reviewed pilot summary {REVIEWED_SUMMARY}; "
                    "refusing to replace it")
    out = pilot_summary_path(month)
    if out.exists():
        return f"refusing to overwrite the existing pilot summary {out.name}"
    doc = {k: v for k, v in summary.items() if k != "run_dir"}
    with open(out, "x") as f:
        f.write(json.dumps(doc, indent=2, sort_keys=True) + "\n")
    return None


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--eval-date", default="2024-02-05")
    ap.add_argument("--region", default="ny_bight", choices=sorted(q1.REGIONS))
    ap.add_argument("--raw-dir", default=str(ROOT / "data/raw"))
    ap.add_argument("--out", default=str(ROOT / "data/gold/q1_pilot"))
    ap.add_argument("--write-doc", action="store_true",
                    help="write aggregate docs/q1_pilot_summary_<month>.json, once (never docs/q1_pilot_summary.json)")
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
        summary["in_study"] = q1.summarize(events, region, summary["scope"]["eval_date"])
        out = run_dir / "summary.resummarized.json"  # the original run summary is left untouched
        out.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
        print(json.dumps(summary["in_study"], indent=2))
        if args.write_doc:
            return _write_doc(summary)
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
    hashes = {d: rep["validation"][d]["sha256"] for d in available}  # re-verified just now, not recalled
    summary = q1.run(raw / dl.file_name(eval_day.isoformat()),
                     [raw / dl.file_name(d) for d in baseline if d in available],
                     region, cfg, available_days=available, out_root=args.out, source_hashes=hashes)
    print(json.dumps({k: summary[k] for k in ("source_snapshot", "receipts_loaded", "events_total", "in_study",
                                              "runtime_seconds")},
                     indent=2))
    print(f"events (with vessel IDs, git-ignored): {summary['run_dir']}/events.jsonl")
    if args.write_doc:
        return _write_doc(summary)
    return 0


def _write_doc(summary: dict) -> int:
    refusal = write_pilot_doc(summary)
    if refusal:
        print(refusal, file=sys.stderr)
        return 2
    month = summary["scope"]["eval_date"][:7]
    print(f"wrote {pilot_summary_path(month).relative_to(ROOT)} (aggregate only)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
