#!/usr/bin/env python3
"""GS-06 review frame for GS-10 (T1 slice; rules agreed on #11). Twin of gs07_review_frame.py.

    python3 scripts/gs06_review_frame.py --events <private q1-yarn-events.jsonl> \
        --slices slices.json --out <new private frame.json> [--summary-out summary.json]

The event file is first checked by GS-10's own ``validation.development.inventory`` against the
reviewed GS-06 month record (default ``docs/q1_month_run.json``) in its canonical-digest mode:
digest, source snapshot, config hash and event count must match, or nothing is written. Then
``coverage_gaps_review.build_frame`` groups gaps into review units with
``validation.review_unit_gap_minutes`` and ``validation.review_stationary_max_km`` from the
config, using the record's own study region for the core-box rule.

``--subthreshold`` builds the U2 frame (30 to under 60 min silences; strata declared on #11)
from a GS-06 run whose config is the shared config with only ``dark_gap_min_minutes`` set to
30: the record's ``config_hash`` must equal that config's hash, or nothing is written. The
shared 60-minute default is never changed. ``--record`` then names that run's record.

``--slices`` is a JSON object of named windows ``{"name": {"start", "end", "region"}}``. For a
development description use one window over the evaluated month (e.g. ``development``); GS-10's
frozen calibration/holdout windows go in a protocol, not here. The frame (MMSIs, refs) is written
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
from ghost_ships.detectors import coverage_gaps as cg  # noqa: E402
from ghost_ships.detectors import coverage_gaps_review as rv  # noqa: E402
from ghost_ships.detectors.q1_pilot import Region, load_thresholds  # noqa: E402
from ghost_ships.validation import development  # noqa: E402


def _write_once(path: Path, text: str, mode: int) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
    with os.fdopen(fd, "w") as fh:
        fh.write(text)


def subthreshold_config_hash(cfg: dict) -> str:
    """Hash of the shared GS-06 config with only ``dark_gap_min_minutes`` set to 30."""
    p = dict(cg._params(cfg))
    p["dark_gap_min_minutes"] = rv.SUB_MIN_MINUTES
    return cg.config_hash(p)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--events", required=True, help="PRIVATE GS-06 events.jsonl of the reviewed run")
    ap.add_argument("--record", default=str(ROOT / "docs/q1_month_run.json"))
    ap.add_argument("--slices", required=True, help="JSON object of named UTC windows")
    ap.add_argument("--config", default=str(ROOT / "configs/config.yaml"))
    ap.add_argument("--out", required=True, help="new private frame JSON (MMSIs)")
    ap.add_argument("--summary-out", help="new identifier-free summary JSON")
    ap.add_argument("--subthreshold", action="store_true",
                    help="U2 frame from a 30-minute run (declared on #11)")
    args = ap.parse_args(argv)
    for p in filter(None, (args.out, args.summary_out)):
        if Path(p).exists():
            print(f"refusing to overwrite {p}", file=sys.stderr)
            return 1
    try:
        record = json.loads(Path(args.record).read_text())
        cfg = load_thresholds(args.config)
        params = rv.params_from_config(cfg)
        if args.subthreshold:
            want = subthreshold_config_hash(cfg)
            if record["config_hash"] != want:
                raise ValueError(f"record config_hash {record['config_hash']} is not the 30-minute run's {want}")
        inv = development.inventory(Path(args.events).read_bytes(), detector="gs06",
                                    source_snapshot=record["source_snapshot"],
                                    config_hash=record["config_hash"],
                                    expected_sha256=record["events_sha256"],
                                    max_records=record["events_total"], digest_mode="gs06-canonical")
        if inv["count"] != record["events_total"]:
            raise ValueError("event count differs from the record")
        slices = json.loads(Path(args.slices).read_text())
        build = rv.build_subthreshold_frame if args.subthreshold else rv.build_frame
        frame = build(inv, slices=slices, in_core=Region(**record["region"]).in_core, **params)
    except (ValueError, KeyError, TypeError) as exc:
        print(f"frame not written: {exc!r}", file=sys.stderr)
        return 1
    summary = dict(rv.summary(frame), record=Path(args.record).name, slices=slices)
    _write_once(Path(args.out), json.dumps(frame, sort_keys=True, indent=1) + "\n", 0o600)
    if args.summary_out:
        _write_once(Path(args.summary_out), json.dumps(summary, sort_keys=True, indent=2) + "\n", 0o644)
    print(json.dumps(summary, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
