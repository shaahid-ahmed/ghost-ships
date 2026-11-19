#!/usr/bin/env python3
"""Exhaustively verify existing pilot days without network or source writes.

Each day is streamed through zstd + strict CSV parsing. Reports contain aggregate
metadata only, with explicit QC/receipt dispositions, not cleaned observation data.
A fresh output directory is required; sources and prior reports are never replaced.
"""
from __future__ import annotations

import argparse
import datetime
import json
import math
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from ghost_ships.ingest.download import file_name, read_manifest
from ghost_ships.ingest.validation import validate_file, ValidationError


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--budget-gib", type=float, default=1.0,
                        help="maximum total compressed bytes to read (default: 1 GiB)")
    parser.add_argument("--dates", nargs="+", default=["2024-01-01", "2024-01-02", "2024-01-03"])
    args = parser.parse_args(argv)
    dates = sorted(args.dates)
    if not math.isfinite(args.budget_gib) or args.budget_gib <= 0:
        parser.error("budget must be positive and finite")
    if len(set(dates)) != len(dates):
        parser.error("duplicate dates are not allowed")
    paths = [(date, args.raw_dir / file_name(date)) for date in dates]
    planned_bytes = sum(path.stat().st_size for _, path in paths)
    if planned_bytes > args.budget_gib * (1 << 30):
        parser.error("requested files exceed the compressed-byte budget")
    manifest = args.raw_dir / "_manifest.jsonl"
    latest = {row["date"]: row for row in read_manifest(manifest) if row.get("date") in dates}
    args.output_dir.mkdir(parents=True, exist_ok=False)
    reports = []
    for date, path in paths:
        try:
            report = validate_file(path, date)
        except ValidationError as exc:
            report = exc.report
        prior = latest.get(date)
        if prior:
            report["source_manifest"] = {
                "path": str(manifest.resolve()), "latest_status": prior.get("status"),
                "recorded_sha256": prior.get("sha256"), "recorded_etag": prior.get("etag"),
                "remote_identity_rechecked": False,
            }
            if prior.get("sha256") != report.get("sha256"):
                report.update(status="failed", error="source manifest checksum differs from current disk")
            elif prior.get("local_bytes") != report.get("local_bytes") or prior.get("server_bytes") != report.get("local_bytes"):
                report.update(status="failed", error="source manifest byte counts differ from current disk")
            elif prior.get("status") not in {"complete", "skipped-existing"}:
                report.update(status="failed", error="latest source manifest record is not complete")
        with (args.output_dir / f"{date}.json").open("x") as output:
            json.dump(report, output, indent=2, sort_keys=True)
            output.write("\n")
        reports.append(report)
        print(f"{date}: {report['status']}; rows={report.get('row_count', 'unknown')}", flush=True)
    parsed_dates = [datetime.date.fromisoformat(date) for date in dates]
    contiguous = all((b - a).days == 1 for a, b in zip(parsed_dates, parsed_dates[1:]))
    summary = {
        "is_complete": all(r["status"] == "validated" for r in reports),
        "counts_complete": all(r.get("scan_complete", False) for r in reports),
        "dates": dates, "contiguous": contiguous,
        "total_rows": sum(r.get("row_count", 0) for r in reports),
        "total_bytes": sum(r.get("local_bytes", 0) for r in reports),
        "budget_bytes": int(args.budget_gib * (1 << 30)),
        "receipt_disposition": {
            key: sum(r.get("receipt_disposition", {}).get(key, 0) for r in reports)
            for key in ("usable", "unusable")},
        "files": reports,
        "scope": "requested files only; no deduplication, detector filtering, or annual inference",
    }
    with (args.output_dir / "summary.json").open("x") as output:
        json.dump(summary, output, indent=2, sort_keys=True)
        output.write("\n")
    return 0 if summary["is_complete"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
