#!/usr/bin/env python3
"""GS-03 CLI: acquire reference layers and write the committed metadata report.

    python3 scripts/fetch_reference.py --list
    python3 scripts/fetch_reference.py --fetch anchorages coastline
    python3 scripts/fetch_reference.py --fetch principal_ports   # USACE polygons, EPSG:3857
    python3 scripts/fetch_reference.py --register wpi ~/Downloads/UpdatedPub150.csv
    python3 scripts/fetch_reference.py --register eez ~/Downloads/World_EEZ_v12_20231025.zip
    python3 scripts/fetch_reference.py --report

Files land in data/reference/<layer>/ (git-ignored). Existing files are never replaced.
--report writes docs/reference_layers.json from the local manifest: metadata only.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.reference import layers as ref  # noqa: E402

REF_DIR = ROOT / "data/reference"
MANIFEST = REF_DIR / "_manifest.jsonl"
REPORT = ROOT / "docs/reference_layers.json"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--fetch", nargs="+", metavar="LAYER")
    ap.add_argument("--register", nargs=2, metavar=("LAYER", "PATH"))
    ap.add_argument("--source", help="URL the --register file was actually downloaded from")
    ap.add_argument("--report", action="store_true")
    args = ap.parse_args(argv)

    if args.list:
        for name, spec in ref.LAYERS.items():
            how = spec["download_url"] if spec["download_mode"] == "fetch" else "MANUAL: " + spec["manual_steps"]
            print(f"{name:11} {spec['title']}\n            {spec['license']}\n            {how}")
        return 0
    failures = 0
    for name in args.fetch or []:
        try:
            rec = ref.fetch(name, REF_DIR)
            ref.append_manifest(MANIFEST, rec)
            print(f"acquired   {name}: {rec['bytes']:,} B sha256={rec['sha256'][:12]} "
                  f"crs={rec['measured_crs']} footprint={rec['footprint']} ({rec['footprint_source']}) "
                  f"rows={rec.get('rows')} version={rec.get('version')!r}")
        except Exception as exc:  # report and continue; nothing is marked acquired
            failures += 1
            print(f"FAILED     {name}: {exc}", file=sys.stderr)
    if args.register:
        name, path = args.register
        try:
            rec = ref.register(name, pathlib.Path(path).expanduser(), REF_DIR, source=args.source)
            ref.append_manifest(MANIFEST, rec)
            print(f"registered {name}: {rec['bytes']:,} B sha256={rec['sha256'][:12]} "
                  f"crs={rec['measured_crs']} footprint={rec['footprint']} ({rec['footprint_source']})")
        except Exception as exc:
            failures += 1
            print(f"FAILED     {name}: {exc}", file=sys.stderr)
    if args.report:
        report = ref.build_report(ref.read_manifest(MANIFEST))
        REPORT.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
        for name, row in report["layers"].items():
            print(f"{name:11} {row['status']}")
    if not (args.list or args.fetch or args.register or args.report):
        ap.print_help()
        return 2
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
