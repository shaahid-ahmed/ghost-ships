#!/usr/bin/env python3
"""GS-17 (U2 slice): build the close-pair map snapshot from a private GS-07 display extract.

    python3 scripts/build_close_pair_snapshot.py --display data/gold/gs07_display/display.jsonl
    make ui                                     # then open /u2_close_pairs.html

The display file comes from scripts/gs07_display_extract.py (run on the cluster, copied to a
git-ignored path). It is checked against its display receipt and the reviewed GS-07 receipt
(docs/gs07_silver_day_parity_yarn_run.json); see ghost_ships.ui.close_pair_snapshot. The snapshot
is labelled PILOT_SAMPLE only when both receipts are the committed, reviewed files; otherwise it
is UNVERIFIED_RUN and the banner says so. Writes dashboard/data/u2_close_pairs.json (git-ignored:
it holds MMSIs). The per-page marker cap is ui_max_events in configs/config.yaml.

The gap layer (PO decision on #18) defaults to the GS-06 pilot run whose events.jsonl matches U1's
reviewed PILOT_ANCHOR digest (the 2024-02-05 pilot). If no run matches, the newest run is used
with a warning and its layer is UNVERIFIED_RUN; --gap-run picks a run explicitly, --no-gap omits it.
"""
from __future__ import annotations

import argparse
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.detectors import q1_pilot as q1  # noqa: E402
from ghost_ships.ui import close_pair_snapshot as snap  # noqa: E402
from ghost_ships.ui import snapshot as u1  # noqa: E402


def pick_gap_run(root: pathlib.Path):
    """Default gap run: the one whose events.jsonl has the reviewed pilot digest (U1's
    ``PILOT_ANCHOR``, the 2024-02-05 pilot named by the PO decision on #18). Otherwise the newest
    run, with a warning; its layer then builds as UNVERIFIED_RUN. Returns (run or None, warning)."""
    runs = sorted(p for p in pathlib.Path(root).glob("run-*") if (p / "events.jsonl").is_file())
    reviewed = [p for p in runs if u1._sha256(p / "events.jsonl") == u1.PILOT_ANCHOR["events_sha256"]]
    if reviewed:
        return reviewed[-1], None
    if runs:
        return runs[-1], (f"no run under {root} has the reviewed pilot's events digest; using the newest, "
                          f"{runs[-1].name}, which is not the reviewed pilot (its layer will be UNVERIFIED_RUN)")
    return None, f"no GS-06 pilot run under {root}; building without the gap layer"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--display", required=True, help="private display.jsonl from gs07_display_extract.py")
    ap.add_argument("--display-receipt", default=str(snap.ANCHOR["display_receipt"]),
                    help="identifier-free display receipt (default: the committed one)")
    ap.add_argument("--gs07-receipt", default=str(snap.ANCHOR["gs07_receipt"]),
                    help="reviewed GS-07 receipt for the same day (default: the committed one)")
    ap.add_argument("--out", default=str(ROOT / "dashboard/data/u2_close_pairs.json"))
    ap.add_argument("--coastline", help="Natural Earth coastline zip (default: data/reference/coastline/*.zip)")
    ap.add_argument("--no-coastline", action="store_true")
    ap.add_argument("--overwrite", action="store_true")
    ap.add_argument("--gap-run", help="GS-06 pilot run for the separate gap layer (default: the run under "
                    "data/gold/q1_pilot whose events match U1's reviewed PILOT_ANCHOR, i.e. the 2024-02-05 "
                    "pilot named by the PO decision on #18; else the newest run, with a warning)")
    ap.add_argument("--no-gap", action="store_true", help="build without the gap layer")
    ap.add_argument("--source-manifest", default=str(ROOT / "data/raw/_manifest.jsonl"))
    ap.add_argument("--raw-dir", default=str(ROOT / "data/raw"))
    ap.add_argument("--expected-summary", default=str(ROOT / "docs/q1_pilot_summary.json"),
                    help="gap layer trust anchor; anything but the committed file is UNVERIFIED_RUN")
    args = ap.parse_args(argv)

    coast = None
    if not args.no_coastline:
        coast = pathlib.Path(args.coastline) if args.coastline else next(
            iter(sorted((ROOT / "data/reference/coastline").rglob("*.zip"))), None)
        if coast is None:
            print("coastline not found; building without a basemap", file=sys.stderr)
    cap = q1.load_thresholds(ROOT / "configs/config.yaml").get("ui_max_events")
    gap_run = None
    if not args.no_gap:
        if args.gap_run:
            gap_run = pathlib.Path(args.gap_run)
        else:
            gap_run, warning = pick_gap_run(ROOT / "data/gold/q1_pilot")
            if warning:
                print(warning, file=sys.stderr)
    try:
        # The gap layer goes through the U1 builder unchanged: same evidence contract and anchor.
        gap = (u1.build_snapshot(gap_run, max_events=cap, coastline=coast,
                                 source_manifest=args.source_manifest, raw_dir=args.raw_dir,
                                 expected_summary=args.expected_summary) if gap_run else None)
        doc = snap.build_snapshot(args.display, gs07_receipt=args.gs07_receipt,
                                  display_receipt=args.display_receipt, page_size=cap,
                                  coastline=coast, gap=gap)
        out = snap.write_snapshot(doc, args.out, overwrite=args.overwrite)
    except (ValueError, KeyError, FileExistsError, FileNotFoundError) as exc:
        print(f"snapshot not written: {exc!r}", file=sys.stderr)
        return 1
    m = doc["manifest"]
    print(f"provenance: {doc['data_provenance']}"
          + ("" if m["provenance"]["verified"] else " (UNVERIFIED: "
             + "; ".join(f"{k}: {v}" for k, v in m["provenance"]["checks"].items() if v != "pass") + ")"))
    print(f"wrote {out}: {m['segments_in_snapshot']} segments {m['segments_by_status']}, "
          f"{m['contacts']} contacts, {m['page_size']} markers per page, "
          f"coastline lines={len(doc['basemap']['lines'])}")
    g = doc["layers"]["gap"]
    print(f"gap layer: {g['status']}" + (f" ({g['date']}, {g['data_provenance']}, "
                                         f"{len(g['events'])} events)" if g["status"] == "loaded" else ""))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
