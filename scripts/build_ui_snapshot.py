#!/usr/bin/env python3
"""GS-12 U1: build the pilot-map snapshot from a finished GS-06 Q1 pilot run.

    python3 scripts/build_ui_snapshot.py                     # newest run in data/gold/q1_pilot
    python3 scripts/build_ui_snapshot.py --run data/gold/q1_pilot/run-...  --overwrite
    make ui                                                  # then open /u1_pilot_map.html

Writes dashboard/data/u1_snapshot.json (git-ignored: it holds MMSIs). The run must reconcile with
its own summary.json or nothing is written. It is labelled PILOT_SAMPLE (real NOAA AIS) only if the
source chain verifies against data/raw (bytes + ingest manifest) and the committed trust anchor
docs/q1_pilot_summary.json, and the anchor's bytes and the run's events.jsonl match the reviewed
digests pinned in ghost_ships.ui.snapshot.PILOT_ANCHOR; otherwise (including any other
--expected-summary or any edited event) it is written as UNVERIFIED_RUN and the banner says so. The display cap is ui_max_events in
configs/config.yaml. The coastline (display context only) is read from data/reference/coastline
when present; fetch it with scripts/fetch_reference.py --fetch coastline.
"""
from __future__ import annotations

import argparse
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.detectors import q1_pilot as q1  # noqa: E402
from ghost_ships.ui import snapshot as snap  # noqa: E402


def newest_run(root: pathlib.Path):
    runs = sorted(p for p in root.glob("run-*") if (p / "events.jsonl").is_file()) if root.is_dir() else []
    return runs[-1] if runs else None


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--run", help="pilot run directory (default: newest under --runs-root)")
    ap.add_argument("--runs-root", default=str(ROOT / "data/gold/q1_pilot"))
    ap.add_argument("--out", default=str(ROOT / "dashboard/data/u1_snapshot.json"))
    ap.add_argument("--coastline", help="Natural Earth coastline zip (default: data/reference/coastline/*.zip)")
    ap.add_argument("--no-coastline", action="store_true")
    ap.add_argument("--overwrite", action="store_true")
    ap.add_argument("--source-manifest", default=str(ROOT / "data/raw/_manifest.jsonl"))
    ap.add_argument("--raw-dir", default=str(ROOT / "data/raw"))
    ap.add_argument("--expected-summary", default=str(ROOT / "docs/q1_pilot_summary.json"),
                    help="compare against another summary; anything but the committed file is UNVERIFIED_RUN")
    args = ap.parse_args(argv)

    run = pathlib.Path(args.run) if args.run else newest_run(pathlib.Path(args.runs_root))
    if run is None:
        print(f"no pilot run under {args.runs_root}; run scripts/q1_pilot_run.py first", file=sys.stderr)
        return 1
    coast = None
    if not args.no_coastline:
        coast = pathlib.Path(args.coastline) if args.coastline else next(
            iter(sorted((ROOT / "data/reference/coastline").rglob("*.zip"))), None)
        if coast is None:
            print("coastline not found; building without a basemap", file=sys.stderr)
    cap = q1.load_thresholds(ROOT / "configs/config.yaml").get("ui_max_events")
    try:
        doc = snap.build_snapshot(run, max_events=cap, coastline=coast,
                                  source_manifest=args.source_manifest, raw_dir=args.raw_dir,
                                  expected_summary=args.expected_summary)
        out = snap.write_snapshot(doc, args.out, overwrite=args.overwrite)
    except (ValueError, FileExistsError, FileNotFoundError) as exc:
        print(f"snapshot not written: {exc}", file=sys.stderr)
        return 1
    m = doc["manifest"]
    print(f"provenance: {doc['data_provenance']}"
          + ("" if m["provenance"]["verified"] else " (UNVERIFIED: "
             + "; ".join(f"{k}: {v}" for k, v in m["provenance"]["checks"].items() if v != "pass") + ")"))
    print(f"wrote {out}: {m['events_in_snapshot']} events, {m['markers']} markers "
          f"(run {m['run_id']}, {m['events_in_run']} events in run, cap {m['cap']}, "
          f"truncated={m['truncated']}, coastline lines={len(doc['basemap']['lines'])})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
