#!/usr/bin/env python3
"""Evaluate a resolved gs17-u2-merge-v1 file against GS-10 promotion-gate thresholds."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.validation import evaluate as ev  # noqa: E402


def _write_once(path: Path, doc: dict) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    with os.fdopen(fd, "w") as fh:
        fh.write(json.dumps(doc, sort_keys=True, indent=2) + "\n")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--merged", required=True, help="resolved gs17-u2-merge-v1 JSON")
    ap.add_argument("--config", default=str(ROOT / "configs/config.yaml"))
    ap.add_argument("--out", required=True, help="new identifier-free evaluation report JSON")
    ap.add_argument("--allow-calibration", action="store_true")
    args = ap.parse_args(argv)
    try:
        import yaml
        merged = json.loads(Path(args.merged).read_text())
        config = yaml.safe_load(Path(args.config).read_text())
        report = ev.evaluate_merge(merged, config, allow_calibration=args.allow_calibration)
        _write_once(Path(args.out), report)
    except (ValueError, KeyError, FileExistsError, FileNotFoundError) as exc:
        print(f"not written: {exc!r}", file=sys.stderr)
        return 1
    print(json.dumps({"mode": report["mode"], "gate": report["gate"],
                      "flagged": {"gate": report["flagged"]["gate"],
                                  "interval_width": report["flagged"]["interval_width"]},
                      "unflagged": {"gate": report["unflagged"]["gate"],
                                    "interval_width": report["unflagged"]["interval_width"]}}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
