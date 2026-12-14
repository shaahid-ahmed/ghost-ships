#!/usr/bin/env python3
"""Slice an already-produced GS-08 full-day events.jsonl/receipt.json down to a bounded
development window, for sharing with GS-10/GS-11 (T5).

    python3 gs08_dev_window_slice.py \\
        --events run-20261214T002559Z/events.jsonl \\
        --receipt run-20261214T002559Z/receipt.json \\
        --window-start 2024-01-02T00:00:00Z --window-end 2024-01-02T01:00:00Z \\
        --out-events dev-window-events.jsonl --out-receipt dev-window-receipt.json

This does NOT rerun Spark: ``identity_evidence_spark.check_identity_evidence_spark`` does
not yet accept a window argument (see identity_evidence.py's own window-aware
check_identity_evidence for the single-machine path), so this instead filters the full
day's already-computed, already-verified events down to one bounded window, dropping any
record whose relevant time(s) are not ALL inside [window_start, window_end) -- a record
that straddles the boundary is dropped rather than partially reported.

**There is no frozen development/holdout split for this project yet**
(configs/config.yaml: "Additional calibration/holdout windows must be selected and frozen
at M0", not done; GS-10 owns freezing that protocol and is still `planned`). This window
is the ad hoc first-event-time hour already used as GS-09's bounded real-data precedent
(docs/implementation_progress.md), reused here only for consistency -- it is NOT an
authoritative development/holdout boundary. Anything produced by this script must be
treated as provisional until GS-10 freezes the real protocol.

Writes two new files (refuses to overwrite either):
* --out-events: the filtered, PRIVATE evidence-record JSONL (still has MMSIs -- GS-10 asked
  for this explicitly for their validation.development work). Share it only the same way the
  parent run's events.jsonl is shared (HDFS, ACL'd to the specific recipient), never commit it.
* --out-receipt: identifier-free summary (population, window, source_snapshot, config_hash,
  recomputed counts for the slice, and a sha256 digest of the filtered events file), safe to
  commit or hand over openly.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile

# Per-kind time field(s) that must ALL fall inside the window for a record to be kept.
# A record is dropped (not partially reported) if it straddles the window boundary.
_TIME_FIELDS = {
    # Keys are the real evidence_kind values scripts/gs08_silver_day.py writes (the plural
    # list-key names from identity_evidence's result dict), not the singular detector-record
    # "kind" implied by event_id -- verified against src/ghost_ships/detectors/identity_evidence.py
    # and scripts/gs08_silver_day.py's `records.append(dict(rec, evidence_kind=kind))` loop.
    "duplicates": ("time",),
    "conflicts": ("time",),
    "speed_edges": ("time_from", "time_to"),
    "isolated_jumps": ("time",),  # neighbour_times checked separately below
    "multi_track": ("episode_start", "episode_end"),
    "split_patterns": (),  # tracks' start/end checked separately below
}


def _in_window(t: str, start: str, end: str) -> bool:
    """Canonical '...Z' UTC strings sort lexicographically same as chronologically."""
    return start <= t < end


def _record_in_window(rec: dict, start: str, end: str) -> bool:
    kind = rec["evidence_kind"]
    for field in _TIME_FIELDS[kind]:
        if not _in_window(rec[field], start, end):
            return False
    if kind == "isolated_jumps":
        if not all(_in_window(t, start, end) for t in rec["neighbour_times"]):
            return False
    if kind == "split_patterns":
        for tr in rec["tracks"]:
            if not (_in_window(tr["start"], start, end) and _in_window(tr["end"], start, end)):
                return False
    return True


def _write_new(path: Path, text: str) -> None:
    """Atomic create; never replaces an existing file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    with os.fdopen(fd, "w") as fh:
        fh.write(text)
    try:
        os.link(tmp, path)  # fails if path exists
    finally:
        os.unlink(tmp)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                  formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--events", required=True, help="the parent full-day run's events.jsonl")
    ap.add_argument("--receipt", required=True, help="the parent full-day run's receipt.json")
    ap.add_argument("--window-start", required=True, help="e.g. 2024-01-02T00:00:00Z")
    ap.add_argument("--window-end", required=True, help="e.g. 2024-01-02T01:00:00Z (exclusive)")
    ap.add_argument("--out-events", required=True, help="PRIVATE filtered JSONL (new file)")
    ap.add_argument("--out-receipt", required=True, help="identifier-free summary (new file)")
    ap.add_argument("--population", default="development",
                    help="label for the slice; GS-10 asked for 'development'")
    args = ap.parse_args(argv)

    out_events_path, out_receipt_path = Path(args.out_events), Path(args.out_receipt)
    for path in (out_events_path, out_receipt_path):
        if path.exists():
            print(f"refusing to overwrite {path}", file=sys.stderr)
            return 1
    if not args.window_start < args.window_end:
        print("window_start must be < window_end", file=sys.stderr)
        return 1

    parent_receipt = json.loads(Path(args.receipt).read_text())
    kept_by_kind = {k: 0 for k in _TIME_FIELDS}
    kept = []
    total = 0
    with open(args.events) as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            total += 1
            rec = json.loads(line)
            if _record_in_window(rec, args.window_start, args.window_end):
                kept.append(rec)
                kept_by_kind[rec["evidence_kind"]] += 1
    kept.sort(key=lambda r: (r["mmsi"], r["event_id"]))
    events_text = "".join(json.dumps(r, sort_keys=True) + "\n" for r in kept)
    _write_new(out_events_path, events_text)
    events_sha256 = hashlib.sha256(events_text.encode()).hexdigest()

    receipt = {
        "status": "gs08_dev_window_slice_ok",
        "note": ("Bounded development-window slice of a parent full-day GS-08 run. No "
                 "frozen development/holdout protocol exists yet (GS-10, planned); this "
                 "window is provisional, reused from GS-09's bounded real-data precedent "
                 "(the first event-time hour) only for consistency, not an authoritative "
                 "split. A record straddling the window boundary was dropped, not "
                 "partially reported."),
        "population": args.population,
        "window_start": args.window_start,
        "window_end": args.window_end,
        "parent_application_id": parent_receipt.get("application_id"),
        "parent_total_records": total,
        "source_snapshots": parent_receipt.get("source_snapshots"),
        "detector": parent_receipt.get("detector"),
        "detector_version": parent_receipt.get("detector_version"),
        "config_hash": parent_receipt.get("config_hash"),
        "thresholds": parent_receipt.get("thresholds"),
        "counts": {
            "records_kept": len(kept),
            "records_kept_by_kind": kept_by_kind,
        },
        "events": {
            "contains_vessel_identifiers": True,
            "count": len(kept),
            "sha256": events_sha256,
        },
        "limitations": parent_receipt.get("limitations"),
    }
    _write_new(out_receipt_path, json.dumps(receipt, indent=2, sort_keys=True) + "\n")
    print(f"kept {len(kept)}/{total} records in [{args.window_start}, {args.window_end})")
    print(json.dumps(receipt, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
