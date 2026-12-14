#!/usr/bin/env python3
"""GS-17 U4 (bounded): build the demo page's data from committed, identifier-free receipts.

    python3 scripts/build_u4_demo.py          # writes dashboard/data/u4_demo.json
    make ui                                   # then open /u4_demo.html

Every value is read from a named path in a receipt under docs/ and carries that receipt's
sha256 (see ghost_ships.ui.demo_u4). A missing path, a non-scalar value, an identifier-like
string, a zero denominator or a receipt whose own accounting does not balance refuses the build;
nothing is filled in by hand. Scope is one development month and single days, not a full year.
LOCAL-ONLY: this page is not part of the public presentation build (scripts/build_presentation_site.py).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.ui import demo_u4 as u4  # noqa: E402


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", type=pathlib.Path, default=ROOT / "dashboard" / "data" / "u4_demo.json")
    ap.add_argument("--calibration-merged", type=pathlib.Path,
                    help="private U2 merge output; writes the identifier-free docs/u2_calibration_gs07_summary.json")
    ap.add_argument("--calibration-record", type=pathlib.Path, help="the calibration draw the merge used")
    args = ap.parse_args(argv)
    if args.calibration_merged:
        if not args.calibration_record:
            ap.error("--calibration-merged needs --calibration-record")
        merged_raw = args.calibration_merged.read_bytes()
        merged = json.loads(merged_raw)
        rec = json.loads(args.calibration_record.read_text())
        if rec.get("fingerprint") != merged.get("review_fingerprint"):
            raise SystemExit("merge and calibration record are for different review sets")
        summary = u4.calibration_summary(merged, protocol_id=rec["protocol"]["id"],
                                         reviewers=rec["protocol"]["reviewers"],
                                         merged_sha256=hashlib.sha256(merged_raw).hexdigest())
        out = ROOT / "docs" / "u2_calibration_gs07_summary.json"
        out.write_text(json.dumps(summary, indent=1, sort_keys=True) + "\n")
        print(f"wrote {out} (status {summary['status']}, {summary['unresolved']} unresolved)")
    data = u4.build(ROOT)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    tmp = args.out.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=1, sort_keys=True) + "\n")
    tmp.replace(args.out)
    n = sum(len(v["metrics"]) + len(v["uncertainty"]) for v in data["views"]) + len(data["gfw"]["metrics"])
    print(f"wrote {args.out} ({len(data['views'])} views, {n} receipt-backed values, "
          f"calibration {data['views'][4]['calibration']['status']})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
