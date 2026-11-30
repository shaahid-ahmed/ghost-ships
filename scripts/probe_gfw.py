#!/usr/bin/env python3
"""GS-04 probe: can we read GFW 2024 events for US waters, and do they map to NOAA MMSIs?

Run from the repository root with the token in the process environment (never commit it):

    export GFW_TOKEN=...            # or: set -a; source .env; set +a
    python3 scripts/probe_gfw.py    # defaults: 2024-01-01 .. 2024-01-03, US EEZ 8456/8453

Writes AGGREGATE metadata only to --summary (default data/gfw_probe/summary.json, gitignored).
Raw API entries are cached under --cache-dir (gitignored) and must not be committed
(AGENT_RULES section 5). Exit codes: 0 = probe ran, 2 = BLOCKED (no token / access refused),
1 = other failure. A blocked or empty result is recorded as such, never as zero agreement.
"""
from __future__ import annotations

import argparse
import collections
import datetime as dt
import json
import pathlib
import statistics
import subprocess
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.validation import gfw  # noqa: E402

# GFW regions.eez values are Marine Regions MRGIDs: 8456 = United States EEZ,
# 8453 = United States EEZ (Hawaii). US territories (e.g. Puerto Rico) are not included yet.
DEFAULT_EEZ = ("8456", "8453")


# ------------------------------------------------------------------ NOAA side
def noaa_file(raw_dir: pathlib.Path, date: str) -> pathlib.Path:
    return raw_dir / f"ais-{date}.csv.zst"


def _decoded_lines(path: pathlib.Path, decoder: list[str]):
    """Stream decoded lines; a decoder failure on a fully read file is an error, not 0 rows."""
    proc = subprocess.Popen([*decoder, str(path)], stdout=subprocess.PIPE,
                            stderr=subprocess.DEVNULL, text=True,
                            encoding="utf-8", errors="replace")
    finished = False
    try:
        for line in proc.stdout:
            yield line
        finished = True
    finally:
        proc.stdout.close()
        if not finished:
            proc.kill()
        rc = proc.wait()
    if rc != 0:
        raise RuntimeError(f"decoder {decoder[0]} failed on {path.name} (exit {rc})")


def count_mmsis_in_noaa(mmsis: set[str], files: list[pathlib.Path],
                        decoder: list[str] | None = None) -> dict[str, dict[str, int]]:
    """Scan each file once; MMSI is the first CSV column. Missing files are reported as None."""
    decoder = decoder or ["zstd", "-dc"]
    counts: dict[str, dict[str, int | None]] = {m: {} for m in mmsis}
    for f in files:
        if not f.exists():
            for m in mmsis:
                counts[m][f.name] = None
            continue
        per = dict.fromkeys(mmsis, 0)
        for line in _decoded_lines(f, decoder):
            m = line.split(",", 1)[0]
            if m in per:
                per[m] += 1
        for m, n in per.items():
            counts[m][f.name] = n
    return counts


def sample_noaa_mmsis(path: pathlib.Path, n: int, decoder: list[str] | None = None) -> list[str]:
    """First ``n`` distinct syntactically valid (9-digit) MMSIs in one NOAA file."""
    decoder = decoder or ["zstd", "-dc"]
    seen: list[str] = []
    for i, line in enumerate(_decoded_lines(path, decoder)):
        if i == 0 and line.startswith("mmsi"):
            continue
        m = line.split(",", 1)[0]
        if len(m) == 9 and m.isdigit() and m not in seen:
            seen.append(m)
            if len(seen) >= n:
                break
    return seen


# ------------------------------------------------------------------ GFW side
def summarize(result: dict, eez: tuple[str, ...], start: str, end: str) -> dict:
    """Aggregate counts only; no per-vessel records leave this function."""
    entries = result["entries"]
    ids = [e.get("id") for e in entries]
    us = [e for e in entries if gfw.in_eez(e, eez)]
    vessels = [e for e in us if not gfw.is_gear(e)]
    shore = [d for d in ((e.get("distances") or {}).get("startDistanceFromShoreKm") for e in us)
             if isinstance(d, (int, float))]
    durations = []
    for e in us:
        try:
            durations.append(float((e.get("gap") or {}).get("durationHours")))
        except (TypeError, ValueError):
            pass
    return {
        "dataset_requested": result["dataset"],
        "dataset_versions": result["versions"],
        "total_reported": result["total"],
        "fetched": len(entries),
        "unique_ids": len(set(ids)),
        "pages": result["pages"],
        "pagination_complete": result["complete"],
        "in_us_eez": len(us),
        "in_us_eez_by_region": dict(collections.Counter(
            ",".join(sorted(gfw.eez_ids(e) & set(eez))) for e in us)),
        "in_us_eez_by_vessel_type": dict(collections.Counter(
            str(gfw.vessel_type(e)) for e in us)),
        "in_us_eez_non_gear": len(vessels),
        "non_gear_starting_in_window": sum(gfw.starts_in_window(e, start, end) for e in vessels),
        "non_gear_spanning_whole_window": sum(gfw.spans_window(e, start, end) for e in vessels),
        "start_distance_from_shore_km": ({"min": min(shore), "max": max(shore)} if shore else None),
        "gap_duration_hours_median": (statistics.median(durations) if durations else None),
    }


def fetch_dataset(token, dataset: str, start: str, end: str, page_size: int, max_pages: int):
    """Encounters has two documented spellings: try each, record which one worked."""
    candidates = gfw.ENCOUNTER_DATASETS if dataset == "encounters" else (
        (gfw.GAPS_DATASET,) if dataset == "gaps" else
        (gfw.PORT_VISITS_DATASET,) if dataset == "port-visits" else (dataset,))
    errors = []
    for name in candidates:
        try:
            return gfw.fetch_all(token, name, start, end, page_size, max_pages), errors
        except gfw.GFWBlocked:
            raise
        except gfw.GFWError as e:
            errors.append(f"{name}: {e}")
    return None, errors


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--start", default="2024-01-01")
    p.add_argument("--end", default="2024-01-04", help="exclusive end date")
    p.add_argument("--datasets", default="gaps,encounters,port-visits",
                   help="comma list: gaps, encounters, port-visits or full dataset IDs")
    p.add_argument("--eez", default=",".join(DEFAULT_EEZ))
    p.add_argument("--page-size", type=int, default=100)
    p.add_argument("--max-pages", type=int, default=200)
    p.add_argument("--raw-dir", default=str(ROOT / "data/raw"))
    p.add_argument("--sample-mmsis", type=int, default=20,
                   help="NOAA MMSIs to look up in GFW vessel search (0 to skip)")
    p.add_argument("--cache-dir", default=str(ROOT / "data/gfw_probe"))
    p.add_argument("--summary", default=str(ROOT / "data/gfw_probe/summary.json"))
    p.add_argument("--decoder", default="zstd -dc", help=argparse.SUPPRESS)
    a = p.parse_args(argv)

    eez = tuple(x.strip() for x in a.eez.split(",") if x.strip())
    raw_dir = pathlib.Path(a.raw_dir)
    cache = pathlib.Path(a.cache_dir)
    decoder = a.decoder.split()
    dates = []
    d = dt.date.fromisoformat(a.start)
    while d < dt.date.fromisoformat(a.end):
        dates.append(d.isoformat())
        d += dt.timedelta(days=1)

    summary = {"probe": "GS-04", "run_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
               "window": {"start": a.start, "end_exclusive": a.end}, "us_eez_ids": list(eez),
               "status": "ok", "datasets": {}, "blocked_reason": None}
    token = gfw.gfw_token()
    code = 0
    pending: dict[str, set[str]] = {}
    try:
        if not token:
            raise gfw.GFWBlocked("GFW_TOKEN is not set in the process environment")
        for name in [x.strip() for x in a.datasets.split(",") if x.strip()]:
            result, errors = fetch_dataset(token, name, a.start, a.end, a.page_size, a.max_pages)
            if result is None:
                summary["datasets"][name] = {"status": "error", "errors": errors}
                code = 1
                continue
            cache.mkdir(parents=True, exist_ok=True)
            (cache / f"{name}.entries.json").write_text(json.dumps(result["entries"]))
            s = summarize(result, eez, a.start, a.end)
            s["spelling_errors"] = errors
            summary["datasets"][name] = s
            pending[name] = {m for e in result["entries"]
                             if gfw.in_eez(e, eez) and not gfw.is_gear(e) and (m := gfw.ssvid(e))}

        # GFW -> NOAA: are the US non-gear vessels in our files for the window? One scan total.
        files = [noaa_file(raw_dir, x) for x in dates]
        avail = [f.name for f in files if f.exists()]
        every = set().union(*pending.values()) if pending else set()
        counts = count_mmsis_in_noaa(every, files, decoder) if every and avail else {}
        for name, mmsis in pending.items():
            s = summary["datasets"][name]
            s["gfw_to_noaa"] = {"mmsis_checked": len(mmsis), "noaa_files_available": avail,
                                "found_in_noaa": (sum(any(counts[m].values()) for m in mmsis)
                                                  if avail else None)}
            print(f"{name}: versions={s['dataset_versions']} total={s['total_reported']} "
                  f"fetched={s['fetched']} unique={s['unique_ids']} pages={s['pages']} "
                  f"complete={s['pagination_complete']} us_eez={s['in_us_eez']} "
                  f"non_gear={s['in_us_eez_non_gear']} found_in_noaa="
                  f"{s['gfw_to_noaa']['found_in_noaa']}/{len(mmsis)}")

        # NOAA -> GFW: ships we know were broadcasting; does GFW know them by the same MMSI?
        if a.sample_mmsis > 0:
            src = next((noaa_file(raw_dir, x) for x in dates if noaa_file(raw_dir, x).exists()), None)
            if src is None:
                summary["noaa_to_gfw"] = {"status": "skipped", "reason": "no NOAA pilot file in raw-dir"}
            else:
                sample = sample_noaa_mmsis(src, a.sample_mmsis, decoder)
                found = 0
                for m in sample:
                    found += gfw.payload_has_ssvid(gfw.search_vessel(token, m), m)
                    time.sleep(0.2)
                summary["noaa_to_gfw"] = {"status": "ok", "noaa_file": src.name,
                                          "sampled": len(sample), "found_by_ssvid": found}
                print(f"NOAA->GFW vessel search: {found} of {len(sample)} MMSIs found by ssvid")
    except gfw.GFWBlocked as e:
        summary["status"], summary["blocked_reason"], code = "BLOCKED", str(e), 2
        print(f"BLOCKED: {e}", file=sys.stderr)
    except gfw.GFWError as e:
        summary["status"], code = f"error: {e}", 1
        print(f"ERROR: {e}", file=sys.stderr)

    out = pathlib.Path(a.summary)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(summary, indent=2) + "\n")
    print(f"summary -> {out}")
    return code


if __name__ == "__main__":
    raise SystemExit(main())
