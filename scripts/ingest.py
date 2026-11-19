#!/usr/bin/env python3
"""GS-02 CLI: plan, fetch and reconcile the published daily AIS files.

    python3 scripts/ingest.py --plan 2024-01-01 2024-01-02 2024-01-03
    python3 scripts/ingest.py --fetch 2024-01-01 2024-01-03 --budget-gib 1.5
    python3 scripts/ingest.py --reconcile 2024-01-01 2024-01-02 2024-01-03

Raw files are immutable: an existing file is never re-fetched or overwritten. Completion
requires matching HEAD/GET length and strong ETag, full zstd decode, frozen CSV header/row
width validation, and SHA-256. Retries restart whole files (no HTTP Range resume). The byte
budget is deliberate: raising it for the full year needs the capacity gate (GS-13) first.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "src"))
from ghost_ships.ingest import download as dl  # noqa: E402

RAW = pathlib.Path("data/raw")
MANIFEST = RAW / "_manifest.jsonl"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--plan", nargs="+", metavar="DATE")
    ap.add_argument("--fetch", nargs="+", metavar="DATE")
    ap.add_argument("--reconcile", nargs="+", metavar="DATE")
    ap.add_argument("--budget-gib", type=float, default=1.0)
    ap.add_argument("--raw-dir", default=str(RAW))
    args = ap.parse_args(argv)
    raw = pathlib.Path(args.raw_dir)
    manifest = raw / "_manifest.jsonl"

    if args.plan:
        report = dl.plan(args.plan, args.budget_gib)
        print(json.dumps({k: report[k] for k in ("total_bytes", "budget_bytes", "errors")},
                         indent=2))
        print(f"{report['total_bytes'] / 2**30:.2f} GiB for {len(args.plan)} day(s)")
        return 0

    if args.fetch:
        planned = dl.plan(args.fetch, args.budget_gib)  # refuses before writing source bytes
        failures = 0
        for date in args.fetch:
            rec = dl.fetch_one(date, raw, expected_meta=planned["metadata"][date])
            print(f"{rec.status:18} {date}  {rec.local_bytes or 0:>12,} B  "
                  f"sha256={(rec.sha256 or '')[:12]}  {rec.error or ''}")
            failures += rec.status == "failed"
        return 1 if failures else 0

    if args.reconcile:
        rep = dl.reconcile(args.reconcile, dl.read_manifest(manifest), raw_dir=raw)
        print(json.dumps(rep, indent=2))
        return 0 if rep["is_complete"] else 1

    ap.print_help()
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
