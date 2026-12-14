#!/usr/bin/env python3
"""GS-17 U2 review workspace: calibration draw, review bundle, vote merge (format: #11).

    # 1. calibration review set from a private GS-07 development frame (never holdout)
    python3 scripts/u2_review.py draw --frame <frame.json> --protocol <protocol.json> \\
        --flagged 25 --unflagged 15 --seed 7 --out <calibration.json>
    # 2. blinded evidence bundle for the page (calibration record, or a PO-approved GS-10 manifest)
    python3 scripts/u2_review.py bundle --review-set <calibration.json|manifest.json> \\
        --frame <frame.json> --events <events.jsonl> --display <display.jsonl>
    make ui     # then /u2_review.html; each reviewer exports their own vote file
    # 3. merge two reviewers' vote files (and an optional adjudication)
    python3 scripts/u2_review.py merge --review-set <...> --votes a.json --votes b.json --out merged.json

A GS-10 manifest is accepted only if ``manifest.read`` reproduces it, it has a draw, and its
fingerprint is listed by the PO in docs/gs10_approved_manifests.json. The events file is checked
against the reviewed GS-07 receipt through GS-10's ``validation.development.inventory``. Every
output is written once, owner-only, except the bundle, which goes to the git-ignored dashboard/data/
(it holds MMSIs and positions). Printed summaries carry no identifiers.
"""
from __future__ import annotations

import argparse
from collections import Counter
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.ui import review_u2 as u2  # noqa: E402
from ghost_ships.validation import development  # noqa: E402


def _write_once(path, doc, mode=0o600) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
    with os.fdopen(fd, "w") as fh:
        fh.write(json.dumps(doc, sort_keys=True, indent=1) + "\n")


def _read(path):
    return json.loads(Path(path).read_text())


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    d = sub.add_parser("draw")
    d.add_argument("--frame", required=True)
    d.add_argument("--protocol", required=True, help="JSON: id, rubric, reason_codes, reviewers, confidence")
    d.add_argument("--flagged", type=int, required=True)
    d.add_argument("--unflagged", type=int, required=True)
    d.add_argument("--seed", type=int, required=True, help="must differ from validation.sampling_seed")
    d.add_argument("--allocation", choices=sorted(u2.ALLOCATIONS), default="proportional",
                   help="floor1 = at least one unit per non-empty stratum (GS-10 on #11)")
    d.add_argument("--config", default=str(ROOT / "configs/config.yaml"))
    d.add_argument("--out", required=True)
    b = sub.add_parser("bundle")
    b.add_argument("--review-set", required=True)
    b.add_argument("--frame", required=True)
    b.add_argument("--events", required=True, help="PRIVATE reviewed events.jsonl (GS-07 segments or GS-06 gaps)")
    b.add_argument("--receipt", default=str(ROOT / "docs/gs07_silver_day_parity_yarn_run.json"),
                   help="GS-07: the reviewed day receipt")
    b.add_argument("--display", help="GS-07 only: PRIVATE display.jsonl from gs07_display_extract.py")
    b.add_argument("--record", default=str(ROOT / "docs/q1_month_run.json"),
                   help="GS-06: the reviewed month record (canonical events digest)")
    b.add_argument("--approved", default=str(u2.APPROVED))
    b.add_argument("--out", default=str(ROOT / "dashboard/data/u2_review_bundle.json"))
    b.add_argument("--overwrite", action="store_true")
    m = sub.add_parser("merge")
    m.add_argument("--review-set", required=True)
    m.add_argument("--votes", action="append", required=True)
    m.add_argument("--adjudication")
    m.add_argument("--approved", default=str(u2.APPROVED))
    m.add_argument("--out", required=True)
    args = ap.parse_args(argv)
    try:
        if args.cmd == "draw":
            import yaml
            seed = yaml.safe_load(Path(args.config).read_text())["validation"]["sampling_seed"]
            rec = u2.calibration_draw(_read(args.frame), _read(args.protocol), flagged=args.flagged,
                                      unflagged=args.unflagged, seed=args.seed, config_seed=seed,
                                      allocation=args.allocation)
            _write_once(args.out, rec)
            print(json.dumps({"mode": rec["mode"], "fingerprint": rec["fingerprint"],
                              "drawn": {s: len(v["ids"]) for s, v in rec["draw"].items()},
                              "not_drawn": rec["not_drawn"]}, indent=1, sort_keys=True))
        elif args.cmd == "bundle":
            rs = u2.load_review_set(args.review_set, approved_path=args.approved)
            frame = _read(args.frame)
            if frame.get("kind") == "gs06_review_frame":
                rec = _read(args.record)
                inv = development.inventory(Path(args.events).read_bytes(), detector="gs06",
                                            source_snapshot=rec["source_snapshot"], config_hash=rec["config_hash"],
                                            expected_sha256=rec["events_sha256"], max_records=rec["events_total"],
                                            digest_mode="gs06-canonical")
                display = None
            else:
                receipt = _read(args.receipt)
                inv = development.inventory(Path(args.events).read_bytes(), detector="gs07",
                                            source_snapshot=receipt["selection"]["source_snapshot"],
                                            config_hash=receipt["config_hash"],
                                            expected_sha256=receipt["events"]["sha256"],
                                            max_records=receipt["events"]["count"])
                if not args.display:
                    raise ValueError("--display is required for a GS-07 frame")
                display = [json.loads(x) for x in Path(args.display).read_text().splitlines() if x.strip()]
            bundle = u2.build_bundle(rs, frame, inv, display)
            out = Path(args.out)
            if out.exists() and not args.overwrite:
                raise FileExistsError(f"{out} exists; pass --overwrite to replace it")
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(json.dumps(bundle, sort_keys=True))
            os.chmod(out, 0o600)
            print(json.dumps({"mode": bundle["mode"], "review_fingerprint": bundle["review_fingerprint"],
                              "detector": bundle["detector"], "units": len(bundle["units"]),
                              "members": sum(len(u.get("segments") or u.get("gaps")) for u in bundle["units"])},
                             sort_keys=True))
        else:
            rs = u2.load_review_set(args.review_set, approved_path=args.approved)
            merged = u2.merge(rs, [_read(p) for p in args.votes],
                              _read(args.adjudication) if args.adjudication else None)
            _write_once(args.out, merged)
            print(json.dumps({"mode": merged["mode"], "status": merged["status"],
                              "unresolved": len(merged["unresolved"]),
                              "agreement_rate": merged["agreement_rate"],
                              "labels": dict(Counter(u["label"] or "unresolved" for u in merged["units"])),
                              "weighted": merged["weighted"]}, sort_keys=True, default=list))
    except (ValueError, KeyError, FileExistsError, FileNotFoundError) as exc:
        print(f"not written: {exc!r}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
