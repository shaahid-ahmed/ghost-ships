#!/usr/bin/env python3
"""GS-17 partial U3 slice: build the replay-console snapshot (PO decisions on #18).

    python3 scripts/build_u3_snapshot.py --synthetic            # labelled fixture, until T4's export exists
    python3 scripts/build_u3_snapshot.py --receipt <run.json> --export <transitions.jsonl>
    make ui                                                      # then /u3_replay.html

A real export must be T4's private ``--transitions-out`` file from
``scripts/gs09_file_replay_seam_day.py`` and pair with that run's receipt (SHA-256 and count);
anything else is refused. It is labelled PILOT_SAMPLE only when the receipt is the reviewed,
pinned one (``replay_u3.ANCHOR``; none yet), otherwise UNVERIFIED_RUN. The per-day panel reads
docs/gs14_completeness_2024.json and docs/gs05_publish_silver_day_run.json as separate sources.
Writes dashboard/data/u3_replay.json (git-ignored: a real export holds MMSIs), owner-only.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.ui import replay_u3 as u3  # noqa: E402


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--synthetic", action="store_true", help="use the labelled synthetic fixture")
    src.add_argument("--receipt", help="GS-09 seam-run receipt carrying transitions_export")
    ap.add_argument("--export", help="PRIVATE gs09-transitions-v1 JSONL paired with --receipt")
    ap.add_argument("--out", default=str(ROOT / "dashboard/data/u3_replay.json"))
    ap.add_argument("--overwrite", action="store_true")
    args = ap.parse_args(argv)
    out = Path(args.out)
    try:
        if args.synthetic:
            receipt, text = u3.synthetic_fixture()
            doc = u3.build_snapshot(receipt, text.encode(), synthetic=True)
        else:
            if not args.export:
                raise ValueError("--export is required with --receipt")
            raw = Path(args.receipt).read_bytes()
            doc = u3.build_snapshot(json.loads(raw), Path(args.export).read_bytes(), synthetic=False,
                                    receipt_sha256=hashlib.sha256(raw).hexdigest())
    except (ValueError, KeyError, FileExistsError, FileNotFoundError) as exc:
        print(f"snapshot not written: {exc!r}", file=sys.stderr)
        return 1
    text = json.dumps(doc, sort_keys=True)
    out.parent.mkdir(parents=True, exist_ok=True)
    try:
        if args.overwrite:  # owner-only temp file in the same directory, then an atomic replace
            fd, tmp = tempfile.mkstemp(dir=out.parent, prefix=".u3-", suffix=".json")
            with os.fdopen(fd, "w") as fh:
                fh.write(text)
            os.replace(tmp, out)
        else:  # exclusive, owner-only creation: never replaces a file, even one created meanwhile
            fd = os.open(out, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "w") as fh:
                fh.write(text)
    except FileExistsError as exc:
        print(f"snapshot not written: {exc!r} (pass --overwrite to replace it)", file=sys.stderr)
        return 1
    print(json.dumps({"provenance": doc["data_provenance"], "alerts": len(doc["feed"]), "held": len(doc["held"]),
                      "days": doc["days"]["gs14"].get("headline") or doc["days"]["gs14"].get("fault")},
                     sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
