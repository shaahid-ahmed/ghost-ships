#!/usr/bin/env python3
"""GS-06 injected-omission controls on the real Q1 pilot traffic.

    python3 scripts/q1_injected_controls.py --run data/gold/q1_pilot/run-20261128T165328Z --write-doc

Re-verifies the oracle run's source files (size, SHA-256, full decode), reloads exactly the
oracle's receipts, then injects omissions into densely reporting vessels and runs the five
controls of ghost_ships.detectors.q1_controls through the oracle's own functions. Every case
also classifies its injected gap against a peer index of all loaded receipts (``subset_exact``).
The verdict is ``passed`` only if the requested --near and --far cases were all selected, every
control met its expectation for every case (focal_only and local_outage against an independent
reference prediction), every subset check held, and at least one adequately covered case went
supported -> coverage_drop. A selection short of the request is ``incomplete`` (exit 3), never a
pass; any other problem is ``failed`` (exit 1). Per-case rows (vessel identifiers) go to a
git-ignored run directory; --write-doc writes the aggregate record docs/q1_injected_controls.json
(no identifiers), only for a passing run.
These are detector-correctness tests on injected omissions, not recall or precision estimates.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.detectors import coverage_gaps as cg  # noqa: E402
from ghost_ships.detectors import q1_controls as qc  # noqa: E402
from ghost_ships.detectors import q1_pilot as q1  # noqa: E402
from ghost_ships.ingest import download as dl  # noqa: E402

DOC = ROOT / "docs/q1_injected_controls.json"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--run", required=True, metavar="RUN_DIR", help="finished q1_pilot_run.py run directory")
    ap.add_argument("--raw-dir", default=str(ROOT / "data/raw"))
    ap.add_argument("--out", default=str(ROOT / "data/gold/q1_controls"))
    ap.add_argument("--near", type=int, default=30, help="near cases required (endpoints within the separation limit)")
    ap.add_argument("--far", type=int, default=10, help="far cases required (endpoints beyond it)")
    ap.add_argument("--gap-minutes", type=float, default=90.0)
    ap.add_argument("--seed", type=int, default=6513)
    ap.add_argument("--write-doc", action="store_true", help=f"write {DOC.relative_to(ROOT)} (passing run only)")
    args = ap.parse_args(argv)

    run_dir = pathlib.Path(args.run)
    summary = json.loads((run_dir / "summary.json").read_text())
    cfg = q1.load_thresholds(ROOT / "configs/config.yaml")
    chash = cg.config_hash(cg._params(cfg))
    if summary["detector_version"] != cg.DETECTOR_VERSION or summary["config_hash"] != chash:
        print(f"run used detector {summary['detector_version']} / config {summary['config_hash']}, "
              f"current is {cg.DETECTOR_VERSION} / {chash}: re-run q1_pilot_run.py first", file=sys.stderr)
        return 2
    scope = summary["scope"]
    eval_day, baseline = scope["eval_date"], scope["baseline_dates"]
    raw = pathlib.Path(args.raw_dir)
    started = time.time()
    print(f"re-verifying {len(baseline) + 1} source files...", flush=True)
    rep = dl.reconcile(baseline + [eval_day], dl.read_manifest(raw / "_manifest.jsonl"), raw_dir=raw)
    hashes = {d: rep["validation"][d]["sha256"] for d in rep["complete"]}
    if hashes != summary["input"]["source_sha256"]:
        print("source files differ from the oracle run; refusing to run controls", file=sys.stderr)
        return 2
    snapshot = q1.source_snapshot_id(hashes)
    reg = scope["region"]
    region = q1.Region(reg["name"], reg["south"], reg["west"], reg["north"], reg["east"], reg["margin_km"])
    print("loading the oracle run's receipts...", flush=True)
    receipts = q1.load_receipts(raw / dl.file_name(eval_day), [raw / dl.file_name(d) for d in baseline],
                                region, {})
    if len(receipts) != summary["receipts_loaded"]:
        print(f"loaded {len(receipts)} receipts, oracle run had {summary['receipts_loaded']}", file=sys.stderr)
        return 2
    days = sorted({eval_day, *baseline})
    window_start = q1.epoch(days[0] + " 00:00:00")
    window_end = q1.epoch(eval_day + " 00:00:00") + 86400
    load_s = time.time() - started

    print(f"selecting {args.near} near and {args.far} far cases (seed {args.seed}) and running "
          "controls...", flush=True)
    t0 = time.time()
    cases, rows, selection = qc.run_controls(
        receipts, cfg, region, eval_day=eval_day, window_start=window_start, window_end=window_end,
        available_days=set(scope["available_days"]), near=args.near, far=args.far,
        gap_minutes=args.gap_minutes, seed=args.seed, source_snapshot=snapshot)
    control_s = time.time() - t0
    results = qc.summarize(rows)
    exact = [r["subset_exact"] for r in rows if "subset_exact" in r]
    decision = qc.verdict(selection, results, exact)
    ok = decision["ok"]
    report = {
        "scope": "GS-06 injected-omission controls on the real Q1 pilot traffic (detector-correctness "
                 "tests on injected omissions; not recall of deliberate AIS disabling, not precision)",
        "oracle_run": run_dir.name, "eval_date": eval_day, "region": reg["name"],
        "detector_version": cg.DETECTOR_VERSION, "config_hash": chash, "source_snapshot": snapshot,
        "receipts": len(receipts), "ok": ok, "status": decision["status"], "problems": decision["problems"],
        "selection": {"seed": args.seed, "gap_minutes": args.gap_minutes, "rule": qc.SELECTION_RULE,
                      **selection},
        "subset_exact": {"checked": len(exact), "identical": sum(exact)},
        "controls": results,
        "seconds": {"verify_and_load": round(load_s, 1), "controls": round(control_s, 1)},
    }
    out = pathlib.Path(args.out) / time.strftime("run-%Y%m%dT%H%M%SZ", time.gmtime())
    out.mkdir(parents=True)
    with open(out / "cases.jsonl", "w") as fh:  # git-ignored: vessel identifiers
        for case in cases:
            fh.write(json.dumps(qc.case_record(case), sort_keys=True) + "\n")
    with open(out / "rows.jsonl", "w") as fh:
        for row in rows:
            fh.write(json.dumps(row, sort_keys=True) + "\n")
    (out / "report.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    if args.write_doc:
        if ok:
            DOC.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
        else:
            print(f"not writing the doc: verdict is {decision['status']}", file=sys.stderr)
    print(json.dumps(report, indent=2, sort_keys=True))
    print(f"per-case rows: {out}")
    print(f"verdict: {decision['status']}" + "".join(f"\n  - {x}" for x in decision["problems"]))
    return {"passed": 0, "failed": 1, "incomplete": 3}[decision["status"]]


if __name__ == "__main__":
    raise SystemExit(main())
