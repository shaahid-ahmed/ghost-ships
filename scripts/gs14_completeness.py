#!/usr/bin/env python3
"""GS-14: may a full-year 2024 Q1 claim be made from these month runs? (draft slice)

Reads committed month records and specs only (aggregate files, no vessel identifiers) and
writes the verdict. Exit status: 0 complete, 3 incomplete, 2 unreadable input.

  python3 scripts/gs14_completeness.py [--config configs/config.yaml] \\
    --run docs/q1_month_run.json docs/q1_month_spec_2024-02.json [--run RECORD SPEC ...] \\
    [--source-manifest manifest.json] [--pilot-days docs/gs14_pilot_days_2024.json] \\
    --out docs/gs14_completeness_2024.json

``--pilot-days``: the preselected pilot days (PO rule, #15); a run counts only if its month
report's pilot is that month's preselected day.

``--source-manifest``: optional JSON {"YYYY-MM-DD": sha256, ...} for the release's daily files;
every source day a run used must then carry that hash.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.detectors import gs14_completeness as gc  # noqa: E402
from ghost_ships.detectors.q1_pilot import load_thresholds  # noqa: E402


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--run", nargs=2, action="append", metavar=("RECORD", "SPEC"), required=True)
    ap.add_argument("--source-manifest")
    ap.add_argument("--pilot-days", default=str(ROOT / "docs/gs14_pilot_days_2024.json"))
    ap.add_argument("--config", default=str(ROOT / "configs/config.yaml"),
                    help="GS-06 config: baseline length and the config hash every run must carry")
    ap.add_argument("--out", required=True)
    args = ap.parse_args(argv)
    runs = []
    try:
        for record_path, spec_path in args.run:
            runs.append((pathlib.Path(record_path).name, json.loads(pathlib.Path(record_path).read_text()),
                         pathlib.Path(spec_path).read_bytes()))
        manifest = json.loads(pathlib.Path(args.source_manifest).read_text()) if args.source_manifest else None
        pilot_days = json.loads(pathlib.Path(args.pilot_days).read_text())
        cfg = load_thresholds(args.config)
    except (OSError, ValueError) as exc:
        print(f"gs14: unreadable input: {exc}", file=sys.stderr)
        return 2
    try:
        verdict = gc.check_year(runs, cfg=cfg, pilot_days=pilot_days, source_manifest=manifest)
    except (KeyError, ValueError) as exc:
        print(f"gs14: unusable config: {exc}", file=sys.stderr)
        return 2
    verdict["inputs"] = [{"record": r, "spec": s} for r, s in args.run]
    pathlib.Path(args.out).write_text(json.dumps(verdict, indent=1, sort_keys=True) + "\n")
    print(f"gs14: {verdict['status']}: {verdict['days_evaluated_once']}/{verdict['days_expected']} days "
          f"evaluated once, {verdict['days_missing']} missing, {len(verdict['runs_rejected'])} runs rejected"
          + (f"; problems: {verdict['problems']}" if verdict["problems"] else ""))
    return 0 if verdict["status"] == "complete" else 3


if __name__ == "__main__":
    sys.exit(main())
