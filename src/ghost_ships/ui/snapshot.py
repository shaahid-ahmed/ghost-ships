"""GS-12 U1: build a bounded UI snapshot from one finished GS-06 Q1 pilot run.

Input is a run directory written by ``scripts/q1_pilot_run.py``: ``events.jsonl`` (every event,
with vessel identifiers) and ``summary.json``. The snapshot carries:

* the evaluation-day events only (baseline-day events are counted in the manifest, not loaded),
  each tagged with the same disposition the pilot summary used, so nothing is silently dropped;
* a manifest that binds the inputs by SHA-256 and states the display cap, truncation and the
  marker count the page must draw;
* optionally, Natural Earth coastline polylines clipped to the pilot view (display context only).

It fails closed when the run does not reconcile with its own summary, or when any event is not
shaped exactly as the gap detector emits it: its id must recompute from the run's detector,
config hash, source snapshot, MMSI and gap start; its evidence refs must be the detector's
``heard_at`` refs for that MMSI and window; its geometry must be absent (censored or no single
location) or two finite lon/lat endpoints; its limitations must be the detector's own caveat.

Internal consistency is not provenance. The snapshot is labelled ``PILOT_SAMPLE`` (real NOAA AIS)
only when the whole source chain verifies (raw file bytes -> latest ``complete`` ingest-manifest
row from the NOAA source -> the run's per-day source hashes -> its recomputed source snapshot ->
the expected pilot summary) **and** that expected summary is the committed trust anchor
``docs/q1_pilot_summary.json`` with exactly the reviewed content digest in ``PILOT_ANCHOR``
**and** the run's whole ``events.jsonl`` has the reviewed digest of the pilot's events (a replay
is byte-identical), so no event field (end time, endpoint, anything) can be edited under the
real-data label. A caller-supplied or locally edited expected summary can still be compared, but
the result is ``UNVERIFIED_RUN``. Anything else is labelled ``UNVERIFIED_RUN`` with the failing
checks listed. The pinned digests live in reviewed code: this guards against changed data files,
not against changed code, and it does not show that the remote publisher is authentic.

The output contains MMSIs, so it must stay in a git-ignored location. Nothing here scores or
interprets an event.
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import struct
import tempfile
import zipfile

from ghost_ships.detectors import coverage_gaps as cg
from ghost_ships.detectors import q1_pilot as q1

VERIFIED, UNVERIFIED = "PILOT_SAMPLE", "UNVERIFIED_RUN"
# Trust anchor for the real-data label: the committed, reviewed pilot summary.
TRUSTED_SUMMARY = Path(__file__).resolve().parents[3] / "docs/q1_pilot_summary.json"
# Reviewed digests of the committed pilot: the summary file's bytes and the full events.jsonl a
# replay of that pilot produces (byte-identical on re-run; contains no identifiers itself).
# Changing these is a reviewed code change; a test pins the summary digest to the committed file.
PILOT_ANCHOR = {
    "summary_sha256": "0a75eff097d1e47daba595439a239f3169d3ee99c7f40aaa6fbad96df67937b8",
    "events_sha256": "2e426f8d75ada87aa1df9a0706053b90f5a526ef81be81db0b9f631e057be277",
}
NOAA_PREFIX = "https://noaaocm.blob.core.windows.net/ais/"
# Appended by coverage_gaps._event when an event has no geometry (drift is tested).
NO_LOCATION_SUFFIX = (" No single location: an endpoint position is missing or contradictory, "
                      "or the gap is open.")
EXPECTED_KEYS = ("source_snapshot", "events_total", "in_study", "config_hash", "detector_version",
                 "receipts_loaded")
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
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def _hex64(x) -> bool:
    return isinstance(x, str) and len(x) == 64 and all(c in "0123456789abcdef" for c in x)


def verify_provenance(summary: dict, *, source_manifest=None, raw_dir=None,
                      expected_summary=None, events_path=None) -> dict:
    """Check each link of the source chain; every check is ``pass``, ``fail: ...`` or ``not checked``."""
    checks = dict.fromkeys(("source_hashes", "source_snapshot", "ingest_manifest", "raw_files",
                            "expected_pilot", "trusted_summary", "pinned_events"), "not checked")
    scope = summary["scope"]
    days = sorted(scope["baseline_dates"] + [scope["eval_date"]])
    hashes = (summary.get("input") or {}).get("source_sha256")
    if not isinstance(hashes, dict) or not hashes:
        checks["source_hashes"] = "fail: summary has no input.source_sha256"
        hashes = None
    elif sorted(hashes) != days or not all(_hex64(v) for v in hashes.values()):
        checks["source_hashes"] = f"fail: source hashes must cover exactly {days} with SHA-256 values"
        hashes = None
    else:
        checks["source_hashes"] = "pass"

    if hashes is not None:
        checks["source_snapshot"] = ("pass" if q1.source_snapshot_id(hashes) == summary["source_snapshot"]
                                     else "fail: source_snapshot does not recompute from source hashes")
        if source_manifest is not None:
            path = Path(source_manifest)
            if not path.is_file():
                checks["ingest_manifest"] = f"fail: no ingest manifest at {path}"
            else:
                latest = {}
                for line in path.read_text().splitlines():
                    if line.strip():
                        row = json.loads(line)
                        latest[row.get("date")] = row  # later rows supersede earlier ones
                bad = [d for d in days
                       if not (latest.get(d, {}).get("status") == "complete"
                               and latest[d].get("sha256") == hashes[d]
                               and str(latest[d].get("url", "")).startswith(NOAA_PREFIX)
                               and str(latest[d].get("url", "")).endswith(f"/ais-{d}.csv.zst"))]
                checks["ingest_manifest"] = (f"fail: no complete NOAA manifest row with the run's hash for {bad}"
                                             if bad else "pass")
        if raw_dir is not None:
            bad = []
            for d in days:
                f = Path(raw_dir) / f"ais-{d}.csv.zst"
                if not f.is_file() or _sha256(f) != hashes[d]:
                    bad.append(d)
            checks["raw_files"] = f"fail: raw file missing or bytes differ for {bad}" if bad else "pass"

    if expected_summary is not None:
        path = Path(expected_summary)
        if not path.is_file():
            checks["expected_pilot"] = f"fail: no expected pilot summary at {path}"
        else:
            exp = json.loads(path.read_text())
            diff = [k for k in EXPECTED_KEYS if exp.get(k) != summary.get(k)]
            if (exp.get("input") or {}).get("source_sha256") != (summary.get("input") or {}).get("source_sha256"):
                diff.append("input.source_sha256")
            for k in ("eval_date", "baseline_dates", "region"):
                if (exp.get("scope") or {}).get(k) != scope.get(k):
                    diff.append(f"scope.{k}")
            checks["expected_pilot"] = f"fail: differs from expected pilot in {diff}" if diff else "pass"
        trusted = Path(TRUSTED_SUMMARY)
        if not (trusted.is_file() and path.is_file() and path.resolve() == trusted.resolve()):
            checks["trusted_summary"] = f"fail: expected pilot is not the committed trust anchor {trusted.name}"
        elif _sha256(path) != PILOT_ANCHOR["summary_sha256"]:
            checks["trusted_summary"] = f"fail: {trusted.name} content differs from the reviewed digest"
        else:
            checks["trusted_summary"] = "pass"

    if events_path is not None:
        checks["pinned_events"] = (
            "pass" if Path(events_path).is_file() and _sha256(Path(events_path)) == PILOT_ANCHOR["events_sha256"]
            else "fail: events.jsonl is not the reviewed pilot run (digest differs)")

    return {"verified": all(v == "pass" for v in checks.values()), "checks": checks,
            "source_sha256": hashes}


_TS = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z")


def _epoch(ts, what: str) -> int:
    if not isinstance(ts, str) or not _TS.fullmatch(ts):
        raise ValueError(f"{what} {ts!r} is not a UTC timestamp like 2024-02-05T01:00:00Z")
    return int(datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp())


def _coord(v, lo, hi) -> bool:
    return type(v) in (int, float) and lo <= v <= hi  # the range test also rejects NaN and inf


def _check_geometry(g, status: str) -> None:
    """None, or exactly the detector's two-endpoint MultiPoint of finite lon/lat numbers."""
    if g is None:
        return
    if status != "final":
        raise ValueError(f"{status} event carries geometry; only closed (final) gaps have endpoints")
    ok = (isinstance(g, dict) and set(g) == {"type", "coordinates"} and g["type"] == "MultiPoint"
          and isinstance(g["coordinates"], list) and len(g["coordinates"]) == 2
          and all(isinstance(c, list) and len(c) == 2 and _coord(c[0], -180, 180) and _coord(c[1], -90, 90)
                  for c in g["coordinates"]))
    if not ok:
        raise ValueError("event geometry must be a MultiPoint of two finite [lon, lat] endpoints")


def _check_event(e: dict) -> None:
    """Fail unless ``e`` is shaped exactly as ``coverage_gaps._event`` emits it."""
    ref = e.get("event_id") or e.get("alert_id")
    if e.get("detector") != cg.DETECTOR:
        raise ValueError(f"only {cg.DETECTOR!r} detector events are supported, got {e.get('detector')!r}")
    status = e.get("status")
    if status not in ("final", "censored"):
        raise ValueError(f"unexpected event status {status!r}")
    parts = e.get("participants")
    if not (isinstance(parts, list) and len(parts) == 1 and isinstance(parts[0], str) and parts[0].isdigit()):
        raise ValueError(f"participants must be one numeric MMSI (event {ref})")
    mmsi = parts[0]
    t0 = _epoch(e.get("window_start"), "window_start")
    if status == "censored":
        if e.get("window_end") is not None:
            raise ValueError(f"censored event has a window_end (event {ref})")
        t1 = None
    else:
        t1 = _epoch(e.get("window_end"), "window_end")
        if t1 <= t0:
            raise ValueError(f"window_end is not after window_start (event {ref})")
    if e.get("event_date") != e["window_start"][:10]:
        raise ValueError(f"event_date does not match window_start (event {ref})")
    ident = hashlib.sha256(json.dumps([e["detector"], e.get("detector_version"), e.get("config_hash"),
                                       e.get("source_snapshot"), [mmsi], t0]).encode()).hexdigest()[:32]
    want = (ident, None) if status == "final" else (None, ident)
    if (e.get("event_id"), e.get("alert_id")) != want:
        raise ValueError(f"event id does not recompute from the run's inputs (event {ref})")
    refs = [f"heard_at:{mmsi}:{t0}"] + ([f"heard_at:{mmsi}:{t1}"] if t1 is not None else [])
    if e.get("evidence_refs") != refs:
        raise ValueError(f"evidence_refs are not the detector's refs for this vessel and window (event {ref})")
    _check_geometry(e.get("geometry"), status)
    expected = cg.LIMITS if e["geometry"] is not None else cg.LIMITS + NO_LOCATION_SUFFIX
    if e.get("limitations") != expected:
        raise ValueError(f"event limitations differ from the gap detector's caveat (event {ref})")


def build_snapshot(run_dir, *, max_events, coastline=None, source_manifest=None, raw_dir=None,
                   expected_summary=None) -> dict:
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
        _check_event(e)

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

    prov = verify_provenance(summary, source_manifest=source_manifest, raw_dir=raw_dir,
                             expected_summary=expected_summary, events_path=events_path)
    n_base = len(scope["baseline_dates"])
    if prov["verified"]:
        banner = (f"PILOT SAMPLE (1 evaluation day {eval_day}, region {region.name}) — real NOAA AIS "
                  f"for that day and region only, with {n_base} baseline days; source chain verified. "
                  f"GS-06 reference gap detector {summary['detector_version']}. "
                  "Candidates for human review, not findings.")
    else:
        failed = sorted(k for k, v in prov["checks"].items() if v != "pass")
        banner = (f"UNVERIFIED RUN ({eval_day}, region {region.name}) — source provenance not verified "
                  f"({', '.join(failed)}). Do not treat as real-data evidence. "
                  f"GS-06 reference gap detector {summary['detector_version']}.")
    if omitted:
        banner += f" Display cap: showing the first {len(shown)} of {len(loaded)} evaluation-day events."

    return {
        "data_provenance": VERIFIED if prov["verified"] else UNVERIFIED,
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
            "provenance": prov,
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
