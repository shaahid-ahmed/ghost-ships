#!/usr/bin/env python3
"""GS-07 review frame for GS-10 (T2 slice; rules agreed on #11).

    python3 scripts/gs07_review_frame.py --segments <private events.jsonl> \
        --slices slices.json --out <new private frame.json> [--summary-out summary.json]

The segment file is first checked by GS-10's own ``validation.development.inventory`` against
the reviewed GS-07 receipt (default ``docs/gs07_silver_day_parity_yarn_run.json``): byte
digest, source snapshot, config hash and record count must match, or nothing is written.
Then ``close_pairs_review.build_frame`` groups segments into review units with
``validation.review_unit_gap_minutes`` and ``encounter_min_hours`` from the config.

``--slices`` is a JSON object of named windows ``{"name": {"start", "end", "region"}}``. For a
development description use one window over the day (e.g. ``development``); GS-10's frozen
calibration/holdout windows go in a protocol, not here. The frame (MMSIs, refs) is written
once, owner-only; ``--summary-out`` is identifier-free and may be committed after review.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.detectors import close_pairs_review as rv  # noqa: E402
from ghost_ships.validation import development  # noqa: E402


def _write_once(path: Path, text: str, mode: int) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
    with os.fdopen(fd, "w") as fh:
        fh.write(text)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--segments", required=True, help="PRIVATE GS-07 events.jsonl of the reviewed run")
    ap.add_argument("--receipt", default=str(ROOT / "docs/gs07_silver_day_parity_yarn_run.json"))
    ap.add_argument("--slices", required=True, help="JSON object of named UTC windows")
    ap.add_argument("--config", default=str(ROOT / "configs/config.yaml"))
    ap.add_argument("--out", required=True, help="new private frame JSON (MMSIs)")
    ap.add_argument("--summary-out", help="new identifier-free summary JSON")
    args = ap.parse_args(argv)
    for p in filter(None, (args.out, args.summary_out)):
        if Path(p).exists():
            print(f"refusing to overwrite {p}", file=sys.stderr)
            return 1
    import yaml
    try:
        receipt = json.loads(Path(args.receipt).read_text())
        params = rv.params_from_config(yaml.safe_load(Path(args.config).read_text()))
        inv = development.inventory(Path(args.segments).read_bytes(), detector="gs07",
                                    source_snapshot=receipt["selection"]["source_snapshot"],
                                    config_hash=receipt["config_hash"],
                                    expected_sha256=receipt["events"]["sha256"],
                                    max_records=receipt["events"]["count"])
        if inv["count"] != receipt["events"]["count"]:
            raise ValueError("segment count differs from the receipt")
        frame = rv.build_frame(inv, slices=json.loads(Path(args.slices).read_text()), **params)
    except (ValueError, KeyError) as exc:
        print(f"frame not written: {exc!r}", file=sys.stderr)
        return 1
    summary = dict(rv.summary(frame), receipt=Path(args.receipt).name,
                   slices=json.loads(Path(args.slices).read_text()))
    _write_once(Path(args.out), json.dumps(frame, sort_keys=True, indent=1) + "\n", 0o600)
    if args.summary_out:
        _write_once(Path(args.summary_out), json.dumps(summary, sort_keys=True, indent=2) + "\n", 0o644)
    print(json.dumps(summary, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
