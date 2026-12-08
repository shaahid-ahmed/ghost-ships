#!/usr/bin/env python3
"""GS-04 probe: can we read GFW 2024 events for US waters, and do they map to NOAA MMSIs?

Run from the repository root with the token in the process environment (never commit it):

    export GFW_TOKEN=...            # or: set -a; source .env; set +a
    python3 scripts/probe_gfw.py    # defaults: 2024-01-01 .. 2024-01-03, US EEZ 8456/8453

Writes AGGREGATE metadata only to --summary (default: a new timestamped
data/gfw_probe/summary[_tiny]_<UTC stamp>.json, gitignored, never overwritten).
Raw API entries are cached under --cache-dir (gitignored) and must not be committed
(AGENT_RULES section 5). Exit codes: 0 = status ok (every requested check fully ran), 1 = partial or error,
2 = BLOCKED (no token / access refused). A blocked or empty result is recorded as such, never as zero agreement.
"""
from __future__ import annotations

import argparse
import collections
import datetime as dt
import json
import os
import re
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
        raise ValueError("validation.gfw_dataset_version is not set in configs/config.yaml")
    return str(v)


def _write_new(path: pathlib.Path, text: str) -> pathlib.Path:
    """Write to a file that must not exist yet; if it does, add the process id. Returns the
    path written. Evidence from an earlier run is never overwritten."""
    for cand in (path, path.with_name(f"{path.stem}_{os.getpid()}{path.suffix}")):
        try:
            with open(cand, "x") as fh:
                fh.write(text)
            return cand
        except FileExistsError:
            continue
    raise FileExistsError(f"{path} and its per-process alternative both exist")

# GFW regions.eez values are Marine Regions MRGIDs: 8456 = United States EEZ, 8453 = United
# States EEZ (Hawaii). This is NOT all US waters: Alaska (8463) is left out on purpose because
# the NOAA MarineCadastre 2024 release we compare against excludes Alaska, and US territories
# (e.g. Puerto Rico) are not included yet.
DEFAULT_EEZ = ("8456", "8453")
EEZ_SCOPE = ("US EEZ 8456 + Hawaii 8453 only; Alaska (8463) excluded to match NOAA "
             "MarineCadastre 2024 coverage; US territories not included")


def client_provenance(root: pathlib.Path = ROOT) -> dict:
    """The git commit the probe ran from, and whether the client code or its config had local
    edits (tracked or untracked)."""
    def git(*args):
        try:
            r = subprocess.run(["git", "-C", str(root), *args], capture_output=True, text=True,
                               timeout=20)
            return r.stdout.strip() if r.returncode == 0 else None
        except (OSError, subprocess.SubprocessError):
            return None
    commit = git("rev-parse", "HEAD")
    dirty = git("status", "--porcelain", "--untracked-files=all", "--",
                "src/ghost_ships/validation", "scripts/probe_gfw.py", "configs/config.yaml")
    return {"client_commit": commit, "client_dirty": None if dirty is None else bool(dirty)}


def default_summary_path(tiny: bool, stamp: str) -> pathlib.Path:
    """Timestamped, so a later run can never overwrite the evidence of an earlier one."""
    return ROOT / "data/gfw_probe" / f"summary{'_tiny' if tiny else ''}_{stamp}.json"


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
        "unique_ids": len({i for i in ids if i not in (None, "")}),
        "duplicate_ids": result.get("duplicate_ids", 0),
        "missing_ids": result.get("missing_ids", 0),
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
        "us_eez_scope": EEZ_SCOPE,
        "non_gear_by_window_position": dict(collections.Counter(
            gfw.window_position(e, start, end) for e in vessels)),
        "non_gear_starting_in_window": sum(gfw.starts_in_window(e, start, end) for e in vessels),
        "non_gear_spanning_whole_window": sum(gfw.spans_window(e, start, end) for e in vessels),
        "start_distance_from_shore_km": ({"min": min(shore), "max": max(shore)} if shore else None),
        "gap_duration_hours_median": (statistics.median(durations) if durations else None),
    }


_UNKNOWN_DATASET = re.compile(
    r"(dataset[^\n]{0,120}?(not found|not exist|does not exist|unknown|is not valid|invalid))"
    r"|((unknown|invalid|non-?existent) dataset)", re.I)


def _unknown_dataset(e: "gfw.GFWHTTPError") -> bool:
    """Did GFW say the dataset itself is unknown? Only a 404, or a 400/422 whose message says
    the dataset is unknown or not found. A 400/422 about dates or other parameters is not a
    spelling problem and must not move on to the other spelling."""
    return e.code == 404 or (e.code in (400, 422) and bool(_UNKNOWN_DATASET.search(str(e))))


def fetch_dataset(token, dataset: str, start: str, end: str, page_size: int, max_pages: int,
                  version: str):
    """Fetch one pinned dataset. Returns (result, fallback_attempts, error).

    Only encounters has two documented spellings, and only an answer that the dataset is
    unknown moves on to the other spelling. Any other failure (a bad request, version or
    identity drift, inconsistent pagination, network) is this dataset's error; access refusal
    (GFWBlocked) propagates and stops the whole probe.
    """
    if dataset == "encounters":
        bases = gfw.ENCOUNTER_BASES
    elif dataset == "gaps":
        bases = (gfw.GAPS_BASE,)
    elif dataset == "port-visits":
        bases = (gfw.PORT_VISITS_BASE,)
    else:
        bases = (dataset.split(":")[0],)
    attempts = []
    for i, base in enumerate(bases):
        name = gfw.pinned(base, version)
        try:
            return gfw.fetch_all(token, name, start, end, page_size, max_pages,
                                 expected_version=version), attempts, None
        except gfw.GFWBlocked:
            raise
        except gfw.GFWHTTPError as e:
            if dataset == "encounters" and _unknown_dataset(e) and i + 1 < len(bases):
                attempts.append(f"{name}: {e}")
                continue
            return None, attempts, f"{name}: {e}"
        except gfw.GFWError as e:
            return None, attempts, f"{name}: {e}"
    return None, attempts, "no dataset spelling succeeded"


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


TINY_FIXED = ("--end", "--datasets", "--page-size", "--max-pages", "--sample-mmsis")
NAMED = ("gaps", "encounters", "port-visits")


def _given(argv: list[str], flag: str) -> bool:
    return any(t == flag or t.startswith(flag + "=") for t in argv)


def main(argv=None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False,   # exact flags only,
                                formatter_class=argparse.RawDescriptionHelpFormatter)  # so --tiny clashes are seen
    p.add_argument("--start", default="2024-01-01")
    p.add_argument("--end", default="2024-01-04", help="exclusive end date")
    p.add_argument("--datasets", default="gaps,encounters,port-visits",
                   help="comma list of gaps, encounters, port-visits, or full dataset IDs; a full "
                        "ID's version suffix must equal the pinned version")
    p.add_argument("--eez", default=",".join(DEFAULT_EEZ))
    p.add_argument("--page-size", type=int, default=100)
    p.add_argument("--max-pages", type=int, default=200)
    p.add_argument("--raw-dir", default=str(ROOT / "data/raw"))
    p.add_argument("--sample-mmsis", type=int, default=20,
                   help="NOAA MMSIs to look up in GFW vessel search (0 to skip)")
    p.add_argument("--cache-dir", default=str(ROOT / "data/gfw_probe"))
    p.add_argument("--summary", default=None,
                   help="summary path (default: data/gfw_probe/summary[_tiny]_<UTC stamp>.json; "
                        "an existing file is never overwritten)")
    p.add_argument("--version", default=None,
                   help="GFW dataset version to pin and enforce (default: configs/config.yaml)")
    p.add_argument("--decoder", default="zstd -dc", help=argparse.SUPPRESS)
    p.add_argument("--tiny", action="store_true",
                   help="acceptance probe: one day (start..start+1), gaps + encounters, 2 events "
                        "per page, at most 3 pages each, 5 identity lookups")
    a = p.parse_args(argv)
    try:
        dt.date.fromisoformat(a.start)
        if not a.tiny:
            dt.date.fromisoformat(a.end)
    except ValueError as e:
        p.error(f"--start/--end must be YYYY-MM-DD: {e}")
    if a.page_size < 1 or a.max_pages < 1 or a.sample_mmsis < 0:
        p.error("--page-size and --max-pages must be >= 1, --sample-mmsis >= 0")
    if a.tiny:
        clash = [f for f in TINY_FIXED if _given(argv, f)]
        if clash:
            p.error(f"--tiny sets {', '.join(TINY_FIXED)} itself; do not combine it with "
                    f"{', '.join(clash)}")
        a.end = (dt.date.fromisoformat(a.start) + dt.timedelta(days=1)).isoformat()
        a.datasets, a.page_size, a.max_pages, a.sample_mmsis = "gaps,encounters", 2, 3, 5

    try:
        if dt.date.fromisoformat(a.end) <= dt.date.fromisoformat(a.start):
            p.error("--end must be after --start")
    except ValueError as e:
        p.error(f"--start/--end must be YYYY-MM-DD: {e}")
    try:
        version = a.version or configured_version()
    except (OSError, ValueError, ImportError) as e:
        p.error(f"cannot read the pinned version from {CONFIG}: {e}")
    version_source = "--version" if a.version else "configs/config.yaml"
    wanted = [x.strip() for x in a.datasets.split(",") if x.strip()]
    if not wanted:
        p.error("--datasets is empty: nothing to probe")
    for w in wanted:
        if w not in NAMED and ":" in w and w.rsplit(":", 1)[1] != version:
            p.error(f"--datasets {w}: version differs from the pinned {version}; "
                    f"pin it with --version instead")
    eez = tuple(x.strip() for x in a.eez.split(",") if x.strip())
    raw_dir = pathlib.Path(a.raw_dir)
    cache = pathlib.Path(a.cache_dir)
    decoder = a.decoder.split()
    dates = []
    d = dt.date.fromisoformat(a.start)
    while d < dt.date.fromisoformat(a.end):
        dates.append(d.isoformat())
        d += dt.timedelta(days=1)
    now = dt.datetime.now(dt.timezone.utc)
    stamp = now.strftime("%Y%m%dT%H%M%SZ")
    out = pathlib.Path(a.summary) if a.summary else default_summary_path(a.tiny, stamp)
    if out.exists():                                 # checked before any request is made
        print(f"refusing to overwrite existing summary {out}", file=sys.stderr)
        return 1

    summary = {"probe": "GS-04", "run_utc": now.isoformat(timespec="seconds"),
               **client_provenance(),
               "window": {"start": a.start, "end_exclusive": a.end}, "us_eez_ids": list(eez),
               "us_eez_scope": EEZ_SCOPE if eez == DEFAULT_EEZ else "custom --eez list",
               "dataset_version_pinned": version, "dataset_version_source": version_source,
               "mode": "tiny" if a.tiny else "full", "page_size": a.page_size,
               "max_pages": a.max_pages,
               "status": None, "datasets": {}, "blocked_reason": None, "errors": []}
    token = gfw.gfw_token()
    pending: dict[str, list[dict]] = {}
    failed_parts = ok_parts = 0
    try:
        if not token:
            raise gfw.GFWBlocked("GFW_TOKEN is not set in the process environment")
        for name in wanted:
            result, attempts, error = fetch_dataset(token, name, a.start, a.end, a.page_size,
                                                    a.max_pages, version)
            if result is None:
                summary["datasets"][name] = {"status": "error", "error": error,
                                             "fallback_attempts": attempts}
                summary["errors"].append(error)
                failed_parts += 1
                print(f"{name}: ERROR {error}", file=sys.stderr)
                continue
            ok_parts += 1
            cache.mkdir(parents=True, exist_ok=True)
            cache_file = _write_new(cache / f"{name}.entries_{stamp}.json",   # tied to this run
                                    json.dumps(result["entries"]))
            s = summarize(result, eez, a.start, a.end)
            s["raw_cache"] = cache_file.name
            # A full run whose walk stopped at the page cap is incomplete evidence, not "ok".
            s["status"] = "ok" if (result["complete"] or a.tiny) else "capped"
            if s["status"] == "capped":
                failed_parts += 1
                summary["errors"].append(f"{name}: walk stopped at --max-pages {a.max_pages} "
                                         f"({len(result['entries'])} of {result['total']})")
            s["fallback_attempts"] = attempts
            s["pagination_checks"] = {
                "checks_enforced": result["checks_enforced"],
                "pages_read": result["pages"], "page_size": a.page_size,
                "versions_reported": result["versions"],
                "walk_complete": result["complete"],
                "note": ("bounded sample: walk_complete is expected to be false" if a.tiny
                         else "full walk: fetched equals total" if result["complete"]
                         else "full walk STOPPED AT THE PAGE CAP: fetched < total; "
                              "raise --max-pages")}
            summary["datasets"][name] = s
            pending[name] = result["entries"]

        # GFW -> NOAA: bounded membership of every participant MMSI in the local NOAA files.
        files = [noaa_file(raw_dir, x) for x in dates]
        for name, events in pending.items():
            s = summary["datasets"][name]
            s["gfw_to_noaa"] = g2n = noaa_presence(events, eez, files, decoder,
                                                   pairs=(name == "encounters"))
            # Nothing US-tagged: nothing to check. Otherwise every day's NOAA file is needed,
            # or the membership counts cover only part of the window and the run is not ok.
            if g2n["events"] and g2n["noaa_files_missing"]:
                g2n["status"] = "incomplete"
                failed_parts += 1
                summary["errors"].append(
                    f"{name}: GFW->NOAA membership checked without "
                    f"{', '.join(g2n['noaa_files_missing'])}")
            else:
                g2n["status"] = "ok"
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
                # Asked for, but could not run: the run is not "ok" (identity unverified).
                summary["noaa_to_gfw"] = {"status": "skipped", "reason": "no NOAA pilot file in raw-dir"}
                failed_parts += 1
                summary["errors"].append("identity sample skipped: no NOAA pilot file in raw-dir")
            else:
                sample = sample_noaa_mmsis(src, a.sample_mmsis, decoder)
                if not sample:
                    failed_parts += 1
                    summary["errors"].append(f"identity sample empty: no valid MMSI in {src.name}")
                day = src.name[4:14]
                day_end = (dt.date.fromisoformat(day) + dt.timedelta(days=1)).isoformat()
                ident = gfw.pinned(gfw.VESSEL_IDENTITY_BASE, version)
                classes: dict[str, int] = collections.Counter()
                versions, deprecated, checks, search_errors = [], [], None, []
                duplicates = 0
                for m in sample:
                    try:
                        r = gfw.search_vessel_all(token, m, ident, expected_version=version)
                        outcome = gfw.identity_outcome(r, m, day, day_end)   # may reject shape
                    except gfw.GFWBlocked:
                        raise
                    except gfw.GFWError as e:
                        classes["search_error"] += 1
                        search_errors.append(str(e))
                        continue
                    versions += [v for v in r["versions"] if v not in versions]
                    deprecated += [x for x in r["deprecated"] if x not in deprecated]
                    duplicates += r["duplicate_entries"]
                    checks = r["checks_enforced"]
                    classes[outcome] += 1
                    time.sleep(0.2)
                shortfall = len(sample) < a.sample_mmsis
                capped = classes["inconclusive_capped"]
                part_status = ("error" if not sample or len(search_errors) == len(sample) else
                               "partial" if search_errors or capped or shortfall else "ok")
                if search_errors:
                    summary["errors"].append(f"vessel search: {search_errors[0]}")
                if capped:
                    summary["errors"].append(f"vessel search: {capped} search(es) stopped at "
                                             f"the page cap without a dated match (inconclusive)")
                if shortfall and sample:
                    summary["errors"].append(f"identity sample short: {len(sample)} of "
                                             f"{a.sample_mmsis} requested MMSIs in {src.name}")
                if part_status != "ok" and sample:        # the empty case was counted above
                    failed_parts += 1
                if part_status != "error":
                    ok_parts += 1
                summary["noaa_to_gfw"] = {
                    "status": part_status, "noaa_file": src.name, "window": [day, day_end],
                    "sample_rule": "first distinct 9-digit MMSIs in the file, not a random draw",
                    "identity_dataset": ident, "identity_versions_reported": versions,
                    "identity_deprecation_headers": deprecated, "checks_enforced": checks,
                    "requested": a.sample_mmsis, "sampled": len(sample),
                    "duplicate_entries": duplicates,
                    "dated_match": classes["dated_match"],
                    "ssvid_outside_window": classes["ssvid_outside_window"],
                    "ssvid_undated": classes["ssvid_undated"],
                    "no_ssvid_match_after_full_search": classes["no_ssvid_match"],
                    "inconclusive_search_capped": classes["inconclusive_capped"],
                    "search_error": classes["search_error"], "search_errors": search_errors[:5],
                    "rule": "selfReportedInfo ssvid == MMSI transmitting within the sample day "
                            "(From < day end, To > day start); all result pages followed"}
                print(f"NOAA->GFW dated identity ({day}): {classes['dated_match']} of {len(sample)} "
                      f"dated matches; {classes['ssvid_outside_window']} ssvid only outside the day; "
                      f"{classes['ssvid_undated']} ssvid undated (unknown); "
                      f"{classes['no_ssvid_match']} no ssvid after full search; "
                      f"{classes['inconclusive_capped']} inconclusive (search capped); "
                      f"{classes['search_error']} search errors")
        summary["status"] = ("ok" if failed_parts == 0 else
                             "error" if ok_parts == 0 else "partial")
        code = 0 if summary["status"] == "ok" else 1
    except gfw.GFWBlocked as e:
        summary["status"], summary["blocked_reason"], code = "BLOCKED", str(e), 2
        print(f"BLOCKED: {e}", file=sys.stderr)
    except gfw.GFWError as e:
        summary["status"], code = "error", 1
        summary["errors"].append(str(e))
        print(f"ERROR: {e}", file=sys.stderr)
    except Exception as e:                           # NOAA decoder, cache write, ...: still record
        summary["status"], code = "error", 1
        summary["errors"].append(f"probe failure: {e!r}")
        print(f"ERROR: {e!r}", file=sys.stderr)

    out.parent.mkdir(parents=True, exist_ok=True)
    written = _write_new(out, json.dumps(summary, indent=2) + "\n")   # never overwrites
    if written != out:
        print(f"{out} appeared during the run; summary written to {written}", file=sys.stderr)
        out = written
    print(f"summary -> {out}  (status {summary['status']})")
    return code


if __name__ == "__main__":
    raise SystemExit(main())
