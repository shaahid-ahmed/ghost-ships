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
"""
from __future__ import annotations

import argparse
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.detectors import q1_pilot as q1  # noqa: E402
from ghost_ships.ui import close_pair_snapshot as snap  # noqa: E402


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
    args = ap.parse_args(argv)

    coast = None
    if not args.no_coastline:
        coast = pathlib.Path(args.coastline) if args.coastline else next(
            iter(sorted((ROOT / "data/reference/coastline").rglob("*.zip"))), None)
        if coast is None:
            print("coastline not found; building without a basemap", file=sys.stderr)
    cap = q1.load_thresholds(ROOT / "configs/config.yaml").get("ui_max_events")
    try:
        doc = snap.build_snapshot(args.display, gs07_receipt=args.gs07_receipt,
                                  display_receipt=args.display_receipt, page_size=cap,
                                  coastline=coast)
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
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
