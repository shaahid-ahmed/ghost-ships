"""GS-06 bounded real-data run of the Q1 reference detector, reading raw daily files directly.

Interim path while the GS-05 lake does not exist: stream validated NOAA daily files, keep one
study region, and run `coverage_gaps.detect` on one evaluation day with whole-week-earlier
baseline days. Pure Python, so it is bounded by region; it is not the Spark pipeline.

What is kept:
- evaluation day: every receipt (valid MMSI + time) of each focal vessel (any vessel with a valid
  position inside the core region that day), wherever it is and even without a position, so the
  heard_at timeline is complete; plus positioned receipts of anyone inside the margin box.
- baseline days: positioned receipts inside the margin box (peer evidence only).

What is counted: closed gaps that start on the evaluation day with BOTH endpoints inside the core
region. Everything else is reported as excluded, never silently dropped. The committed summary
is aggregate-only: no MMSIs, names or positions.
"""
from __future__ import annotations

import calendar
from collections import Counter
import csv
import hashlib
import io
import json
import math
import pathlib
import re
import statistics
import subprocess
import time
from dataclasses import dataclass, asdict

from ghost_ships.detectors import coverage_gaps as cg
from ghost_ships.ingest.validation import HEADER, classify

MMSI_RE = re.compile(r"[0-9]{9}\Z")
I_MMSI, I_TIME, I_LON, I_LAT = (HEADER.index(c) for c in ("mmsi", "base_date_time", "longitude", "latitude"))
_DAY0: dict[str, int] = {}

REGIONS = {
    # Busy, receiver-dense approaches to New York / New Jersey; a starting choice, not a claim.
    "ny_bight": dict(south=40.20, west=-74.30, north=40.90, east=-73.30),
}


@dataclass(frozen=True)
class Region:
    name: str
    south: float
    west: float
    north: float
    east: float
    margin_km: float

    def in_core(self, lat: float, lon: float) -> bool:
        return self.south <= lat <= self.north and self.west <= lon <= self.east

    def in_margin(self, lat: float, lon: float) -> bool:
        dlat = self.margin_km / 111.32
        dlon = self.margin_km / (111.32 * math.cos(math.radians(max(abs(self.south), abs(self.north)))))
        return (self.south - dlat <= lat <= self.north + dlat
                and self.west - dlon <= lon <= self.east + dlon)


def epoch(ts: str) -> int:
    day = ts[:10]
    base = _DAY0.get(day)
    if base is None:
        base = _DAY0[day] = calendar.timegm((int(ts[:4]), int(ts[5:7]), int(ts[8:10]), 0, 0, 0))
    return base + int(ts[11:13]) * 3600 + int(ts[14:16]) * 60 + int(ts[17:19])


def _position(lat_s: str, lon_s: str):
    try:
        lat, lon = float(lat_s), float(lon_s)
    except ValueError:
        return None
    if math.isfinite(lat) and math.isfinite(lon) and -90 <= lat <= 90 and -180 <= lon <= 180:
        return lat, lon
    return None


def stream_rows(path, decoder: str = "zstd"):
    """Decode one daily file; the header must match the frozen 2024 schema."""
    proc = subprocess.Popen([decoder, "-q", "-d", "-c", "-M128MB", "--", str(path)], stdout=subprocess.PIPE)
    try:
        reader = csv.reader(io.TextIOWrapper(proc.stdout, encoding="utf-8", errors="replace", newline=""))
        if next(reader, None) != HEADER:
            raise ValueError(f"{pathlib.Path(path).name}: header differs from the frozen 2024 schema")
        yield from reader
    except BaseException:
        proc.kill()  # stopped early (error or abandoned generator): not a decode verdict
        raise
    finally:
        proc.stdout.close()
        rc = proc.wait()
    if rc != 0:  # reached only after the whole file was read
        raise ValueError(f"{pathlib.Path(path).name}: decoder failed with exit code {rc}")


def _rows_to_receipts(path, keep, stats):
    source_day = pathlib.Path(path).name[4:14]
    read = bad_mmsi = bad_time = outside = kept = 0
    out = []
    for row in stream_rows(path):
        read += 1
        if len(row) <= I_LAT:
            bad_time += 1
            continue
        mmsi, ts = row[I_MMSI], row[I_TIME]
        if not MMSI_RE.fullmatch(mmsi):
            bad_mmsi += 1
            continue
        if classify("base_date_time", ts) != "valid":  # same rule as GS-02 ingest: shape AND calendar
            bad_time += 1
            continue
        if ts[:10] != source_day:  # quarantined, as in the GS-05 adapter
            outside += 1
            continue
        pos = _position(row[I_LAT], row[I_LON])
        if keep(mmsi, pos):
            out.append(cg.Receipt(mmsi, epoch(ts), pos[0] if pos else None, pos[1] if pos else None))
            kept += 1
    name = pathlib.Path(path).name
    stats.setdefault("files", {})[name] = {"rows_read": read, "rows_kept": kept}
    stats["rows_invalid_mmsi"] = stats.get("rows_invalid_mmsi", 0) + bad_mmsi
    stats["rows_invalid_time"] = stats.get("rows_invalid_time", 0) + bad_time
    stats["rows_outside_source_date"] = stats.get("rows_outside_source_date", 0) + outside
    return out


def load_receipts(eval_path, baseline_paths, region: Region, stats: dict) -> list:
    """One evaluation day: the pilot's selection (see load_receipts_window)."""
    return load_receipts_window([eval_path], baseline_paths, region, stats)


def load_receipts_window(eval_paths, baseline_paths, region: Region, stats: dict) -> list:
    """Receipts for one or more evaluation days plus earlier baseline days.

    Focal vessels: a valid MMSI with a valid position inside the core box on ANY evaluation day
    (any timestamp). Every evaluation day keeps every usable receipt of every focal vessel, so a
    focal vessel's timeline is complete across the evaluation days, plus positioned receipts of
    anyone inside the margin box. Baseline days keep margin receipts only (peer evidence).
    """
    eval_paths = list(eval_paths)
    focal = set()
    for eval_path in eval_paths:  # pass 1: who is in the core region on an evaluation day
        for row in stream_rows(eval_path):
            if len(row) > I_LAT and MMSI_RE.fullmatch(row[I_MMSI]):
                pos = _position(row[I_LAT], row[I_LON])
                if pos and region.in_core(*pos):
                    focal.add(row[I_MMSI])
    stats["focal_vessels"] = len(focal)
    near = lambda pos: pos is not None and region.in_margin(*pos)
    receipts = []
    for eval_path in eval_paths:
        receipts += _rows_to_receipts(eval_path, lambda m, pos: m in focal or near(pos), stats)
    for path in baseline_paths:
        receipts += _rows_to_receipts(path, lambda m, pos: near(pos), stats)
    return receipts


def summarize(events, region: Region, eval_day: str) -> dict:
    """Every event lands in exactly one disposition; a mismatch is an error, not a footnote."""
    counted, excluded, censored, censored_other = [], Counter(), 0, 0
    for e in events:
        if e["status"] == "censored":
            if e["event_date"] == eval_day:
                censored += 1
            else:
                censored_other += 1
            continue
        if e["status"] != "final":
            continue  # unexpected status: caught by the reconciliation check below
        if e["event_date"] != eval_day:
            excluded["other_day"] += 1
        elif e["geometry"] is None:
            excluded["endpoint_conflict" if "endpoint_conflict" in e["evidence"].get("reasons", [])
                     else "no_endpoint_position"] += 1
        elif not all(region.in_core(lat, lon) for lon, lat in e["geometry"]["coordinates"]):
            excluded["endpoint_outside_core"] += 1
        else:
            counted.append(e)
    by_cov = Counter(e["coverage_status"] for e in counted)
    reasons = Counter(r for e in counted if e["coverage_status"] == "unknown" for r in e["evidence"]["reasons"])
    durations = {}
    for cov in by_cov:
        mins = [e["evidence"]["duration_minutes"] for e in counted if e["coverage_status"] == cov]
        durations[cov] = {"median_minutes": round(statistics.median(mins), 1), "max_minutes": round(max(mins), 1)}
    separation, vessels = {}, {}
    for cov in by_cov:  # descriptive only: these bucket edges are not decision thresholds
        group = [e for e in counted if e["coverage_status"] == cov]
        seps = [e["evidence"].get("endpoint_separation_km") for e in group]
        separation[cov] = {"<0.1": sum(1 for x in seps if x is not None and x < 0.1),
                           "0.1-1": sum(1 for x in seps if x is not None and 0.1 <= x < 1),
                           "1-10": sum(1 for x in seps if x is not None and x >= 1)}
        per = Counter(e["participants"][0] for e in group)
        vessels[cov] = {"distinct": len(per), "max_gaps_one_vessel": max(per.values())}
    accounted = len(counted) + sum(excluded.values()) + censored + censored_other
    if accounted != len(events):
        raise ValueError(f"summary accounted for {accounted} of {len(events)} events")
    return {"final_by_coverage": dict(sorted(by_cov.items())), "unknown_reasons": dict(sorted(reasons.items())),
            "endpoint_separation_km": separation, "vessels": vessels,
            "duration_by_coverage": durations, "excluded": dict(sorted(excluded.items())),
            "censored_on_eval_day": censored, "censored_other_day": censored_other}


def load_thresholds(path) -> dict:
    """Read config with PyYAML if installed, else the top-level numeric keys (all GS-06 needs)."""
    text = pathlib.Path(path).read_text()
    try:
        import yaml
        return yaml.safe_load(text)
    except ImportError:
        cfg = {}
        for line in text.splitlines():
            m = re.match(r"^([a-z_]+):\s*([0-9.]+)\s*(#.*)?$", line)
            if m:
                cfg[m.group(1)] = float(m.group(2)) if "." in m.group(2) else int(m.group(2))
        return cfg


def source_snapshot_id(source_hashes: dict) -> str:
    """Deterministic identifier of the exact validated inputs (date -> SHA-256)."""
    return hashlib.sha256(json.dumps(sorted(source_hashes.items())).encode()).hexdigest()


def run(eval_path, baseline_paths, region: Region, cfg: dict, *, available_days: set,
        out_root, source_hashes: dict) -> dict:
    eval_path = pathlib.Path(eval_path)
    eval_day = eval_path.name[4:14]
    used = [eval_day] + [pathlib.Path(p).name[4:14] for p in baseline_paths]
    missing = [d for d in used if not re.fullmatch(r"[0-9a-f]{64}", str(source_hashes.get(d, "")))]
    if missing:
        raise ValueError("no validated source hash for " + ", ".join(missing))
    hashes = {d: source_hashes[d] for d in sorted(used)}
    source_snapshot = source_snapshot_id(hashes)
    started = time.time()
    stats: dict = {}
    receipts = load_receipts(eval_path, baseline_paths, region, stats)
    days = sorted({eval_day} | {pathlib.Path(p).name[4:14] for p in baseline_paths})
    window_start = epoch(days[0] + " 00:00:00")
    window_end = epoch(eval_day + " 00:00:00") + 86400
    events = cg.detect(receipts, cfg, window_start=window_start, window_end=window_end,
                       available_days=available_days, source_snapshot=source_snapshot)
    in_study = summarize(events, region, eval_day)
    run_id = time.strftime("run-%Y%m%dT%H%M%SZ", time.gmtime())
    out = pathlib.Path(out_root) / run_id
    n = 1
    while out.exists():  # never overwrite an earlier run
        n += 1
        out = pathlib.Path(out_root) / f"{run_id}-{n}"
    out.mkdir(parents=True)
    with open(out / "events.jsonl", "w") as fh:  # git-ignored: every event, with vessel identifiers
        for e in events:
            fh.write(json.dumps(e, sort_keys=True) + "\n")
    summary = {
        "scope": {"eval_date": eval_day, "baseline_dates": sorted(pathlib.Path(p).name[4:14] for p in baseline_paths),
                  "available_days": sorted(available_days & set(days)),
                  "region": asdict(region), "note": "one evaluation day, one region, raw files; not the lake or Spark"},
        "detector_version": cg.DETECTOR_VERSION, "config_hash": cg.config_hash(cg._params(cfg)),
        "source_snapshot": source_snapshot,
        "input": {k: v for k, v in stats.items() if k != "files"} | {"files": stats.get("files", {}),
                                                                      "source_sha256": hashes},
        "receipts_loaded": len(receipts), "events_total": len(events), "in_study": in_study,
        "runtime_seconds": round(time.time() - started, 1), "run_dir": str(out),
    }
    (out / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
    return summary
