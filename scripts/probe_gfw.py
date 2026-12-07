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

CONFIG = ROOT / "configs/config.yaml"


def configured_version(path: pathlib.Path = CONFIG) -> str:
    """The frozen GFW dataset version from configs/config.yaml (validation.gfw_dataset_version)."""
    import yaml  # pinned core dependency
    cfg = yaml.safe_load(path.read_text()) or {}
    v = (cfg.get("validation") or {}).get("gfw_dataset_version")
    if not v:
        raise SystemExit("validation.gfw_dataset_version is not set in configs/config.yaml")
    return str(v)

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
        "duplicate_ids": result.get("duplicate_ids", 0),
        "pages": result["pages"],
        "pagination_complete": result["complete"],
        "us_eez_rule": "GFW regions.eez label (the event's mean point); the track need not "
                       "intersect the EEZ",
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


def fetch_dataset(token, dataset: str, start: str, end: str, page_size: int, max_pages: int,
                  version: str):
    """Pinned identifiers. Encounters has two documented spellings: only a "no such
    dataset" answer (HTTP 400/404/422) moves on to the other one; any other failure
    (version drift, inconsistent pagination, network) stops the probe."""
    bases = (gfw.ENCOUNTER_BASES if dataset == "encounters" else
             (gfw.GAPS_BASE,) if dataset == "gaps" else
             (gfw.PORT_VISITS_BASE,) if dataset == "port-visits" else (dataset.split(":")[0],))
    errors = []
    for base in bases:
        name = gfw.pinned(base, version)
        try:
            return gfw.fetch_all(token, name, start, end, page_size, max_pages,
                                 expected_version=version), errors
        except gfw.GFWHTTPError as e:
            if e.code not in (400, 404, 422):
                raise
            errors.append(f"{name}: {e}")
    return None, errors


def noaa_presence(events: list[dict], eez: tuple[str, ...], files: list[pathlib.Path],
                  decoder: list[str], pairs: bool = False) -> dict:
    """Bounded membership check: does each participant MMSI of the US-tagged, non-gear events
    appear anywhere in the NOAA files that exist locally? Not a check at the event's own
    times, so it says nothing about why a vessel is absent.

    With ``pairs`` (encounters), every event is in the denominator. An event whose partner
    ``ssvid`` is missing is counted as ``partner_ssvid_missing`` and its all-participants
    outcome is unknown: it is neither "present" nor "absent", and it is never dropped.
    """
    us = [e for e in events if gfw.in_eez(e, eez) and not gfw.is_gear(e)]
    primary = {m for e in us if (m := gfw.ssvid(e))}
    partner = {m for e in us if (m := gfw.partner_ssvid(e))}
    avail = [f for f in files if f.exists()]
    every = primary | partner
    counts = count_mmsis_in_noaa(every, avail, decoder) if every and avail else {}
    present = {m for m, c in counts.items() if any(c.values())}
    out = {"noaa_files_checked": [f.name for f in avail],
           "noaa_files_missing": [f.name for f in files if not f.exists()],
           "rule": "MMSI appears in the listed NOAA files; not checked at the event's times",
           "primary": {"mmsis": len(primary), "present": len(primary & present) if avail else None},
           # every US-tagged non-gear event stays visible, including those GFW gives no MMSI
           "events": len(us),
           "primary_ssvid_missing": sum(1 for e in us if not gfw.ssvid(e))}
    if pairs:
        known = [e for e in us if gfw.ssvid(e) and gfw.partner_ssvid(e)]
        out["partner"] = {"mmsis": len(partner), "present": len(partner & present) if avail else None}
        out["partner_ssvid_missing"] = sum(1 for e in us if not gfw.partner_ssvid(e))
        out["events_all_participants_present"] = (
            sum(all(m in present for m in gfw.participant_ssvids(e)) for e in known)
            if avail else None)
        out["events_all_participants_unknown"] = len(us) - len(known)
    return out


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
    p.add_argument("--version", default=None,
                   help="GFW dataset version to pin and enforce (default: configs/config.yaml)")
    p.add_argument("--decoder", default="zstd -dc", help=argparse.SUPPRESS)
    p.add_argument("--tiny", action="store_true",
                   help="acceptance probe: one day (start..start+1), gaps + encounters, 2 events "
                        "per page, at most 3 pages each, 5 identity lookups; summary_tiny.json")
    a = p.parse_args(argv)
    if a.tiny:
        fixed = {"--end": (a.end, "2024-01-04"), "--datasets": (a.datasets, "gaps,encounters,port-visits"),
                 "--page-size": (a.page_size, 100), "--max-pages": (a.max_pages, 200),
                 "--sample-mmsis": (a.sample_mmsis, 20)}
        clash = [k for k, (got, default) in fixed.items() if got != default]
        if clash:
            p.error(f"--tiny sets {', '.join(fixed)} itself; do not combine it with {', '.join(clash)}")
        a.end = (dt.date.fromisoformat(a.start) + dt.timedelta(days=1)).isoformat()
        a.datasets, a.page_size, a.max_pages, a.sample_mmsis = "gaps,encounters", 2, 3, 5
        if a.summary == str(ROOT / "data/gfw_probe/summary.json"):
            a.summary = str(ROOT / "data/gfw_probe/summary_tiny.json")

    version = a.version or configured_version()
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
               "dataset_version_pinned": version,
               "mode": "tiny" if a.tiny else "full", "page_size": a.page_size,
               "max_pages": a.max_pages,
               "status": "ok", "datasets": {}, "blocked_reason": None}
    token = gfw.gfw_token()
    code = 0
    pending: dict[str, list[dict]] = {}
    try:
        if not token:
            raise gfw.GFWBlocked("GFW_TOKEN is not set in the process environment")
        for name in [x.strip() for x in a.datasets.split(",") if x.strip()]:
            result, errors = fetch_dataset(token, name, a.start, a.end, a.page_size, a.max_pages,
                                           version)
            if result is None:
                summary["datasets"][name] = {"status": "error", "errors": errors}
                code = 1
                continue
            cache.mkdir(parents=True, exist_ok=True)
            (cache / f"{name}.entries.json").write_text(json.dumps(result["entries"]))
            s = summarize(result, eez, a.start, a.end)
            s["spelling_errors"] = errors
            # Reaching here means fetch_all's checks held on every page read: entries list,
            # stable integer total, nextOffset strictly advancing, pinned version reported.
            s["pagination_checks"] = {
                "pages_read": result["pages"], "page_size": a.page_size,
                "entries_list_and_stable_total": True, "offsets_advanced": True,
                "version_verified": result["versions"],
                "walk_complete": result["complete"],
                "note": ("bounded sample: walk_complete is expected to be false" if a.tiny
                         else "full walk: fetched must equal total when complete")}
            summary["datasets"][name] = s
            pending[name] = result["entries"]

        # GFW -> NOAA: bounded membership of every participant MMSI in the local NOAA files.
        files = [noaa_file(raw_dir, x) for x in dates]
        for name, events in pending.items():
            s = summary["datasets"][name]
            s["gfw_to_noaa"] = g2n = noaa_presence(events, eez, files, decoder,
                                                   pairs=(name == "encounters"))
            part = (f" partner_present={g2n['partner']['present']}/{g2n['partner']['mmsis']}"
                    f" events_all_present={g2n['events_all_participants_present']}/{g2n['events']}"
                    f" (unknown, ssvid missing: {g2n['events_all_participants_unknown']})"
                    ) if "partner" in g2n else ""
            print(f"{name}: versions={s['dataset_versions']} total={s['total_reported']} "
                  f"fetched={s['fetched']} unique={s['unique_ids']} dup={s['duplicate_ids']} "
                  f"pages={s['pages']} complete={s['pagination_complete']} "
                  f"us_eez_tagged={s['in_us_eez']} non_gear={s['in_us_eez_non_gear']} "
                  f"primary_present={g2n['primary']['present']}/{g2n['primary']['mmsis']} "
                  f"(events={g2n['events']}, ssvid missing={g2n['primary_ssvid_missing']}){part} "
                  f"(NOAA files: {','.join(g2n['noaa_files_checked']) or 'none'})")

        # NOAA -> GFW: ships we know were broadcasting; does GFW know them by the same MMSI?
        if a.sample_mmsis > 0:
            src = next((noaa_file(raw_dir, x) for x in dates if noaa_file(raw_dir, x).exists()), None)
            if src is None:
                summary["noaa_to_gfw"] = {"status": "skipped", "reason": "no NOAA pilot file in raw-dir"}
            else:
                sample = sample_noaa_mmsis(src, a.sample_mmsis, decoder)
                day = src.name[4:14]
                day_end = (dt.date.fromisoformat(day) + dt.timedelta(days=1)).isoformat()
                classes: dict[str, int] = collections.Counter()
                versions, deprecated = [], []
                for m in sample:
                    r = gfw.search_vessel_all(token, m, gfw.pinned(gfw.VESSEL_IDENTITY_BASE, version),
                                              expected_version=version)
                    versions += [v for v in r["versions"] if v not in versions]
                    deprecated += [d for d in r["deprecated"] if d not in deprecated]
                    classes[gfw.identity_outcome(r, m, day, day_end)] += 1
                    time.sleep(0.2)
                summary["noaa_to_gfw"] = {
                    "status": "ok", "noaa_file": src.name, "window": [day, day_end],
                    "identity_dataset": gfw.pinned(gfw.VESSEL_IDENTITY_BASE, version),
                    "identity_versions_reported": versions,
                    "identity_deprecation_headers": deprecated, "sampled": len(sample),
                    "dated_match": classes["dated_match"],
                    "ssvid_outside_window": classes["ssvid_outside_window"],
                    "ssvid_undated": classes["ssvid_undated"],
                    "no_ssvid_match_after_full_search": classes["no_ssvid_match"],
                    "inconclusive_search_capped": classes["inconclusive_capped"],
                    "rule": "selfReportedInfo ssvid == MMSI with transmissionDateFrom/To covering "
                            "the sample day; all result pages followed"}
                print(f"NOAA->GFW dated identity ({day}): {classes['dated_match']} of {len(sample)} "
                      f"dated matches; {classes['ssvid_outside_window']} ssvid only outside the day; "
                      f"{classes['ssvid_undated']} ssvid undated (unknown); "
                      f"{classes['no_ssvid_match']} no ssvid after full search; "
                      f"{classes['inconclusive_capped']} inconclusive (search capped)")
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
