"""GS-12 U1: build a bounded UI snapshot from one finished GS-06 Q1 pilot run.

Input is a run directory written by ``scripts/q1_pilot_run.py``: ``events.jsonl`` (every event,
with vessel identifiers) and ``summary.json``. The snapshot carries:

* the evaluation-day events only (baseline-day events are counted in the manifest, not loaded),
  each tagged with the same disposition the pilot summary used, so nothing is silently dropped;
* a manifest that binds the inputs by SHA-256 and states the display cap, truncation and the
  marker count the page must draw;
* optionally, Natural Earth coastline polylines clipped to the pilot view (display context only).

It fails closed when the run does not reconcile with its own summary. The output contains MMSIs,
so it must stay in a git-ignored location. Nothing here scores or interprets an event.
"""
from __future__ import annotations

from collections import Counter
import hashlib
import json
import math
import os
from pathlib import Path
import struct
import tempfile
import zipfile

from ghost_ships.detectors import q1_pilot as q1

PROVENANCE = "PILOT_SAMPLE"
NATURAL_EARTH = ("Made with Natural Earth. Free vector and raster map data @ naturalearthdata.com. "
                 "Natural Earth 1:10m coastline, public domain; display context only.")
LOADED = ("in_study", "endpoint_outside_core", "endpoint_conflict", "no_endpoint_position",
          "censored")
NOT_LOADED = ("other_day", "censored_other_day")


def disposition(e: dict, region: q1.Region, eval_day: str) -> str:
    """The pilot summary's disposition for one event (mirrors ``q1_pilot.summarize``).

    ``build_snapshot`` re-runs ``summarize`` and checks these counts against it, so a drift
    between the two is an error rather than a mislabelled row.
    """
    if e["status"] == "censored":
        return "censored" if e["event_date"] == eval_day else "censored_other_day"
    if e["status"] != "final":
        raise ValueError(f"unexpected event status {e['status']!r}")
    if e["event_date"] != eval_day:
        return "other_day"
    if e["geometry"] is None:
        return ("endpoint_conflict" if "endpoint_conflict" in e["evidence"].get("reasons", [])
                else "no_endpoint_position")
    if not all(region.in_core(lat, lon) for lon, lat in e["geometry"]["coordinates"]):
        return "endpoint_outside_core"
    return "in_study"


def _check_counts(counts: Counter, in_study: dict) -> None:
    expect = {
        "in_study": sum(in_study["final_by_coverage"].values()),
        "censored": in_study["censored_on_eval_day"],
        "censored_other_day": in_study["censored_other_day"],
        **in_study["excluded"],
    }
    got = {k: v for k, v in counts.items() if v}
    if got != {k: v for k, v in expect.items() if v}:
        raise ValueError(f"dispositions {got} do not reconcile with summary in_study {expect}")


def view_box(region: q1.Region) -> dict:
    """Region plus its coverage margin, using the same widening as ``Region.in_margin``."""
    dlat = region.margin_km / 111.32
    dlon = region.margin_km / (111.32 * math.cos(math.radians(max(abs(region.south),
                                                                   abs(region.north)))))
    return {"south": region.south - dlat, "north": region.north + dlat,
            "west": region.west - dlon, "east": region.east + dlon}


def _shp_polylines(data: bytes):
    if len(data) < 100 or struct.unpack(">i", data[:4])[0] != 9994:
        raise ValueError("not an ESRI shapefile")
    if struct.unpack("<i", data[32:36])[0] != 3:
        raise ValueError("coastline shapefile must be PolyLine (type 3)")
    pos = 100
    while pos + 8 <= len(data):
        length = struct.unpack(">i", data[pos + 4:pos + 8])[0] * 2
        rec = data[pos + 8:pos + 8 + length]
        pos += 8 + length
        if struct.unpack("<i", rec[:4])[0] == 0:  # null shape
            continue
        n_parts, n_points = struct.unpack("<2i", rec[36:44])
        parts = list(struct.unpack(f"<{n_parts}i", rec[44:44 + 4 * n_parts])) + [n_points]
        base = 44 + 4 * n_parts
        pts = [struct.unpack("<2d", rec[base + 16 * i:base + 16 * i + 16]) for i in range(n_points)]
        for a, b in zip(parts, parts[1:]):
            yield pts[a:b]


def coastline_lines(zip_path, view: dict) -> list:
    """Coastline runs with a vertex inside ``view``, plus one neighbour each side for continuity.

    A segment whose two vertices both lie outside the view is not drawn; at 1:10m vertex
    density this only matters for views far smaller than a pilot region.
    """
    with zipfile.ZipFile(zip_path) as z:
        name = next((n for n in z.namelist() if n.lower().endswith(".shp")), None)
        if name is None:
            raise ValueError(f"no .shp member in {zip_path}")
        data = z.read(name)
    inside = lambda p: view["west"] <= p[0] <= view["east"] and view["south"] <= p[1] <= view["north"]
    out = []
    for line in _shp_polylines(data):
        flags = [inside(p) for p in line]
        keep = [flags[i] or (i > 0 and flags[i - 1]) or (i + 1 < len(line) and flags[i + 1])
                for i in range(len(line))]
        run = []
        for p, k in zip(line, keep):
            if k:
                run.append([round(p[0], 5), round(p[1], 5)])
            elif run:
                out.append(run)
                run = []
        if run:
            out.append(run)
    return [r for r in out if len(r) >= 2]


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def build_snapshot(run_dir, *, max_events, coastline=None) -> dict:
    if type(max_events) is not int or max_events < 1:
        raise ValueError("max_events must be a positive integer")
    run_dir = Path(run_dir)
    summary_path, events_path = run_dir / "summary.json", run_dir / "events.jsonl"
    summary = json.loads(summary_path.read_text())
    events = [json.loads(line) for line in events_path.read_text().splitlines() if line.strip()]
    if summary["events_total"] != len(events):
        raise ValueError(f"summary events_total {summary['events_total']} != {len(events)} events")
    for key in ("source_snapshot", "detector_version", "config_hash"):
        bad = {e[key] for e in events} - {summary[key]}
        if bad:
            raise ValueError(f"{key} differs from the run summary: {sorted(bad)}")
    for e in events:
        if not str(e.get("limitations") or "").strip():
            raise ValueError("every event needs its limitations text")

    scope = summary["scope"]
    reg, eval_day = scope["region"], scope["eval_date"]
    region = q1.Region(reg["name"], reg["south"], reg["west"], reg["north"], reg["east"],
                       reg["margin_km"])
    if q1.summarize(events, region, eval_day) != summary["in_study"]:
        raise ValueError("events.jsonl no longer reproduces the summary's in_study block")
    tagged = [dict(e, disposition=disposition(e, region, eval_day)) for e in events]
    counts = Counter(e["disposition"] for e in tagged)
    _check_counts(counts, summary["in_study"])

    loaded = sorted((e for e in tagged if e["disposition"] in LOADED),
                    key=lambda e: (e["window_start"], e["event_id"] or e["alert_id"]))
    shown = loaded[:max_events]
    omitted = len(loaded) - len(shown)

    view = view_box(region)
    if coastline is not None:
        basemap = {"source": "Natural Earth 1:10m coastline", "attribution": NATURAL_EARTH,
                   "file_sha256": _sha256(Path(coastline)), "lines": coastline_lines(coastline, view),
                   "note": "Display context only; not used by any detector."}
    else:
        basemap = {"source": None, "attribution": None, "file_sha256": None, "lines": [],
                   "note": "Coastline not loaded (fetch it with scripts/fetch_reference.py)."}

    n_base = len(scope["baseline_dates"])
    banner = (f"PILOT SAMPLE (1 evaluation day {eval_day}, region {region.name}) — real NOAA AIS "
              f"for that day and region only, with {n_base} baseline days. GS-06 reference gap detector "
              f"{summary['detector_version']}. Candidates for human review, not findings.")
    if omitted:
        banner += f" Display cap: showing the first {len(shown)} of {len(loaded)} evaluation-day events."

    return {
        "data_provenance": PROVENANCE,
        "banner": banner,
        "scope": {"eval_date": eval_day, "baseline_dates": scope["baseline_dates"],
                  "region": reg, "note": scope.get("note")},
        "view": view,
        "manifest": {
            "run_id": run_dir.name,
            "events_sha256": _sha256(events_path),
            "summary_sha256": _sha256(summary_path),
            "source_snapshot": summary["source_snapshot"],
            "detector_version": summary["detector_version"],
            "config_hash": summary["config_hash"],
            "events_in_run": len(events),
            "dispositions": dict(sorted(counts.items())),
            "not_loaded": {k: counts[k] for k in NOT_LOADED if counts[k]},
            "events_in_snapshot": len(shown),
            "markers": sum(e["geometry"] is not None for e in shown),
            "cap": max_events,
            "truncated": omitted > 0,
            "omitted": omitted,
        },
        "basemap": basemap,
        "events": shown,
    }


def write_snapshot(doc: dict, out, *, overwrite: bool = False) -> Path:
    out = Path(out)
    if out.exists() and not overwrite:
        raise FileExistsError(f"{out} exists; pass overwrite to replace it")
    out.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=out.parent, prefix=".u1-", suffix=".json")
    with os.fdopen(fd, "w") as fh:
        json.dump(doc, fh, sort_keys=True, separators=(",", ":"))
    os.replace(tmp, out)  # atomic: the page never reads a half-written snapshot
    return out
