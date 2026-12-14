"""GS-17 (U2 slice): private display records for GS-07 close-pair segments.

The GS-07 ``events.jsonl`` carries participants, times, distances and row keys, but no positions,
so nothing in it can be placed on a map. ``display_records`` re-derives, for each segment of a
``close_pairs_day.run_day`` result, what a reviewer needs to see:

* ``closest``: the two **observed** fixes (one per participant) of the contact with the smallest
  separation. Nothing is interpolated; the page draws these two points and no line between them.
* ``separation``: one ``[seconds after window_start, metres]`` point per contact, in time order
  (the contact time is the earlier of its two report times), for the separation-over-time chart.

Each record also repeats the segment's events fields (all but ``contact_rows``) and a
``segment_key``: the first 32 hex digits of the SHA-256 of that segment's exact ``events.jsonl``
line (without its newline), which binds the record to the reviewed GS-07 output. The records hold MMSIs: keep the file
private (cluster home or a git-ignored path). ``display_receipt`` is identifier-free.

It fails closed when a contact's row is not among the fixes, when the number of contacts differs
from the segment's ``n_contacts``, or when the recomputed closest separation differs from the
segment's ``min_dist_m``. Nothing here scores or interprets a segment: proximity only.
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
import hashlib
import json

from ghost_ships.common.geo import haversine_m
from ghost_ships.detectors import close_pairs_day as cpd

DISPLAY_VERSION = "gs07-display-v1"


def _iso(t: float) -> str:
    return datetime.fromtimestamp(t, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def ordered(segments) -> list:
    """The order ``scripts/gs07_silver_day.py`` writes segments in."""
    return sorted(segments, key=lambda s: (s.start, s.mmsi_a, s.mmsi_b))


def event_line(seg) -> str:
    return json.dumps(cpd.segment_record(seg), sort_keys=True) + "\n"


def events_text(segments) -> str:
    """Byte-identical to the GS-07 driver's ``events.jsonl`` for the same segments (tested)."""
    return "".join(event_line(s) for s in ordered(segments))


def _fix_view(f) -> dict:
    return {"mmsi": f.mmsi, "t": _iso(f.t), "lat": f.lat, "lon": f.lon}


def display_records(segments, fixes) -> list:
    where = {f.row_id: f for f in fixes}
    out = []
    for seg in ordered(segments):
        line = event_line(seg)
        rec = json.loads(line)
        points = []
        for pair in seg.contact_rows:
            rows = pair if isinstance(pair, tuple) else (pair,)
            if len(rows) != 2:
                raise ValueError(f"contact {rows!r} is not a pair of row keys")
            try:
                fa, fb = where[rows[0]], where[rows[1]]
            except KeyError as exc:
                raise ValueError(f"contact row {exc.args[0]!r} is not among the fixes") from None
            if {fa.mmsi, fb.mmsi} != {seg.mmsi_a, seg.mmsi_b}:
                raise ValueError("contact rows do not belong to the segment's two participants")
            if fa.mmsi != seg.mmsi_a:
                fa, fb = fb, fa
            points.append((min(fa.t, fb.t), haversine_m(fa.lat, fa.lon, fb.lat, fb.lon), fa, fb))
        if len(points) != seg.n_contacts:
            raise ValueError(f"segment holds {len(points)} contacts but n_contacts is {seg.n_contacts}")
        if not points:
            raise ValueError("segment has no contacts")
        points.sort(key=lambda p: (p[0], p[1]))
        best = min(points, key=lambda p: (p[1], p[0]))
        if round(best[1], 1) != rec["min_dist_m"]:
            raise ValueError(f"recomputed closest separation {best[1]:.1f} m differs from "
                             f"min_dist_m {rec['min_dist_m']}")
        rec.pop("contact_rows")
        rec.update({
            "segment_key": hashlib.sha256(line.rstrip("\n").encode()).hexdigest()[:32],
            "detector": "close_pair",
            "closest": {"t": _iso(best[0]), "dist_m": round(best[1], 1),
                        "a": _fix_view(best[2]), "b": _fix_view(best[3])},
            "separation": [[int(round(t - seg.start)), round(d, 1)] for t, d, _, _ in points],
        })
        out.append(rec)
    return out


def display_text(records) -> str:
    return "".join(json.dumps(r, sort_keys=True, allow_nan=False) + "\n" for r in records)


def display_receipt(records, text: str, *, events_text: str) -> dict:
    """Identifier-free digests and counts (no MMSIs, row keys or positions)."""
    status = Counter(r["status"] for r in records)
    return {
        "kind": "gs07_display_extract", "display_version": DISPLAY_VERSION,
        "events": {"count": events_text.count("\n"),
                   "sha256": hashlib.sha256(events_text.encode()).hexdigest()},
        "display": {"count": len(records), "sha256": hashlib.sha256(text.encode()).hexdigest(),
                    "separation_points": sum(len(r["separation"]) for r in records),
                    "contains_vessel_identifiers": True},
        "segments_by_status": {k: status.get(k, 0) for k in cpd.STATUSES},
        "note": ("Private display extract for the GS-17 close-pair map: closest-approach fixes and "
                 "separation over time per GS-07 segment. Proximity only; port context unknown."),
    }
