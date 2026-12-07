"""GS-06 Q1 reference detector: coverage-qualified AIS gaps (single-node oracle).

Pure Python and deliberately small: it pins the semantics the Spark job must reproduce
exactly (PLAN section 5, T1). It is for fixtures and bounded windows, not the full year.

A gap is a period with no received report from one MMSI. It never establishes that a
transmitter was switched off, and the missing track is unobserved: geometry carries the two
known endpoints only. Coverage qualification asks a narrower question: were OTHER vessels
near EACH endpoint heard during the silence itself (reports before the last focal receipt or
after its return do not count), and was that normal for this place and time of week? Every
threshold is read from config; a missing key fails closed.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import math

from ghost_ships.common.geo import haversine_m

DETECTOR = "gaps"
DETECTOR_VERSION = "gs06-oracle-0.2"  # 0.2: interval-clipped peers, both endpoints, conflicts
SCHEMA_VERSION = "event-draft-1"
COVERAGE_STATES = ("supported", "coverage_drop", "unknown")
REQUIRED = ("dark_gap_min_minutes", "dark_gap_max_review_hours", "coverage_bin_minutes",
            "coverage_radius_km", "coverage_max_endpoint_separation_km",
            "coverage_min_distinct_peers", "coverage_min_supported_fraction",
            "coverage_baseline_days", "coverage_min_baseline_windows", "coverage_min_baseline_ratio")
WEEK_S = 7 * 86400
LIMITS = ("Candidate for review only. A gap is a period with no received AIS report from this "
          "MMSI in the published (one-minute filtered) source; it does not show that the "
          "transmitter was off. The route between the endpoints is unobserved. Peer reports "
          "show reception for those peers only.")


@dataclass(frozen=True)
class Receipt:
    """One source row reduced to what the heard_at timeline needs. Position may be unusable."""
    mmsi: str
    t: int                      # UTC epoch seconds
    lat: float | None
    lon: float | None

    @property
    def position(self) -> tuple[float, float] | None:
        try:
            lat, lon = float(self.lat), float(self.lon)
        except (TypeError, ValueError):
            return None
        if math.isfinite(lat) and math.isfinite(lon) and -90 <= lat <= 90 and -180 <= lon <= 180:
            return lat, lon
        return None


def _params(cfg: dict) -> dict:
    missing = [k for k in REQUIRED if k not in cfg]
    if missing:
        raise KeyError("missing GS-06 threshold(s) in config: " + ", ".join(missing))
    return {k: cfg[k] for k in REQUIRED}


def config_hash(params: dict) -> str:
    return hashlib.sha256(json.dumps(params, sort_keys=True).encode()).hexdigest()[:16]


def _iso(t: int) -> str:
    return datetime.fromtimestamp(t, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _day(t: int) -> str:
    return datetime.fromtimestamp(t, tz=timezone.utc).strftime("%Y-%m-%d")


def _heard_point(group: list[Receipt]):
    """Collapse same-second receipts into (t, position, conflict).

    Identical fixes are one observation. Two different valid fixes for one MMSI at one second
    are an identity/position conflict: the point stays heard, but no position is chosen.
    """
    positions = {r.position for r in group if r.position is not None}
    if len(positions) > 1:
        return group[0].t, None, True
    return group[0].t, (positions.pop() if positions else None), False


def _timeline(receipts) -> dict[str, list[tuple[int, tuple[float, float] | None]]]:
    by_key: dict[tuple[str, int], list[Receipt]] = defaultdict(list)
    for r in receipts:
        by_key[(r.mmsi, int(r.t))].append(r)
    out: dict[str, list] = defaultdict(list)
    for (mmsi, _), group in by_key.items():
        out[mmsi].append(_heard_point(group))
    for points in out.values():
        points.sort(key=lambda p: p[0])
    return out


def _gaps_from_points(mmsi, points, min_s, carry=None):
    """Closed gaps between consecutive heard points. `carry` is the previous chunk's last point."""
    gaps = []
    prev = carry
    for point in points:
        if prev is not None and point[0] - prev[0] > min_s:
            gaps.append((mmsi, prev, point))
        prev = point
    return gaps, prev


class _PeerIndex:
    """Positioned receipts bucketed by coverage bin (bin = floor(t / bin_seconds))."""

    def __init__(self, bin_s: int):
        self.bin_s = bin_s
        self.bins: dict[int, list[tuple[str, int, float, float]]] = defaultdict(list)

    def add(self, receipts) -> None:
        for r in receipts:
            pos = r.position
            if pos is not None:
                self.bins[int(r.t) // self.bin_s].append((r.mmsi, int(r.t), pos[0], pos[1]))

    def distinct_peers(self, b: int, centers, radius_m: float, focal: str, lo: int, hi: int) -> int:
        """Distinct other MMSIs heard strictly inside (lo, hi) within radius of EVERY centre.

        Returns the minimum over centres, so a bin counts only as well as its weaker endpoint.
        """
        near = [set() for _ in centers]
        for mmsi, t, lat, lon in self.bins.get(b, ()):
            if mmsi == focal or not lo < t < hi:
                continue
            for i, c in enumerate(centers):
                if haversine_m(lat, lon, c[0], c[1]) <= radius_m:
                    near[i].add(mmsi)
        return min(len(n) for n in near)


def _gap_bins(t_start: int, t_end: int, bin_s: int) -> list[int]:
    """Bins whose [start, end) interval intersects the open silence (t_start, t_end)."""
    return list(range(t_start // bin_s, -(-t_end // bin_s)))


def _covered(bins, bin_s, window_start, window_end, days) -> bool:
    start, end = bins[0] * bin_s, (bins[-1] + 1) * bin_s
    if start < window_start or end > window_end:
        return False
    return all(_day(t) in days for t in range(start - start % 86400, end, 86400))


def _classify(mmsi, prev, nxt, p, index, window_start, window_end, days):
    bin_s = int(p["coverage_bin_minutes"] * 60)
    radius = p["coverage_radius_km"] * 1000
    per_week = WEEK_S // bin_s

    def peer_counts(k: int) -> list[int]:
        bins = [x - k * per_week for x in _gap_bins(prev[0], nxt[0], bin_s)]
        lo, hi = prev[0] - k * WEEK_S, nxt[0] - k * WEEK_S
        return [index.distinct_peers(x, (prev[1], nxt[1]), radius, mmsi, lo, hi) for x in bins]

    return decide_coverage(prev, nxt, p, peer_counts, window_start, window_end, days)


def decide_coverage(prev, nxt, p, peer_counts, window_start, window_end, days):
    """Classify one closed gap from its endpoints and per-bin distinct-peer counts.

    `peer_counts(k)` returns, for the silence shifted k weeks back (k = 0 is the silence
    itself), the distinct-peer count per coverage bin in bin order (minimum over both
    endpoints, peers strictly inside the shifted silence). It is only called for gaps that
    need coverage evidence. The single-node oracle and the Spark job both call this function,
    so thresholds, rounding and state precedence are shared code, not two implementations.
    """
    bin_s = int(p["coverage_bin_minutes"] * 60)
    t_start, t_end = prev[0], nxt[0]
    reasons = []
    duration = t_end - t_start
    if duration > p["dark_gap_max_review_hours"] * 3600:
        reasons.append("long_gap")
    if not all(_day(t) in days for t in range(t_start - t_start % 86400, t_end + 1, 86400)):
        reasons.append("ingestion_hole")
    a, b = prev[1], nxt[1]
    separation_km = None
    if prev[2] or nxt[2]:
        reasons.append("endpoint_conflict")
    elif a is None or b is None:
        reasons.append("endpoint_no_position")
    else:
        separation_km = round(haversine_m(a[0], a[1], b[0], b[1]) / 1000, 3)
        if separation_km > p["coverage_max_endpoint_separation_km"]:
            reasons.append("endpoints_far_apart")

    evidence = {"duration_minutes": duration / 60, "endpoint_separation_km": separation_km,
                "bin_minutes": p["coverage_bin_minutes"], "peer_rule": "min_over_endpoints_inside_silence",
                "peer_counts": [], "supported_bins": None,
                "supported_fraction": None, "observed_mean_peers": None, "baseline_mean_peers": None,
                "baseline_windows": 0, "observed_to_baseline": None}
    if a is not None and b is not None and "long_gap" not in reasons:
        bins = _gap_bins(t_start, t_end, bin_s)
        counts = list(peer_counts(0))
        if len(counts) != len(bins):
            raise ValueError("peer counts do not cover every bin of the silence")
        supported = sum(c >= p["coverage_min_distinct_peers"] for c in counts)
        weekly = []
        per_week = WEEK_S // bin_s
        for k in range(1, int(p["coverage_baseline_days"]) // 7 + 1):
            shifted = [x - k * per_week for x in bins]
            if _covered(shifted, bin_s, window_start, window_end, days):
                week = list(peer_counts(k))
                if len(week) != len(shifted):
                    raise ValueError("baseline peer counts do not cover every shifted bin")
                weekly.append(sum(week) / len(shifted))
        observed = sum(counts) / len(counts)
        evidence.update(peer_counts=counts, supported_bins=supported,
                        supported_fraction=round(supported / len(counts), 4),
                        observed_mean_peers=round(observed, 4), baseline_windows=len(weekly))
        if len(weekly) < p["coverage_min_baseline_windows"]:
            reasons.append("insufficient_baseline")
        else:
            base = sum(weekly) / len(weekly)
            evidence["baseline_mean_peers"] = round(base, 4)
            if base == 0:
                reasons.append("zero_baseline")
            else:
                evidence["observed_to_baseline"] = round(observed / base, 4)

    if reasons:
        status = "unknown"
    elif evidence["observed_to_baseline"] < p["coverage_min_baseline_ratio"]:
        status = "coverage_drop"
    elif evidence["supported_fraction"] >= p["coverage_min_supported_fraction"]:
        status = "supported"
    else:
        status, reasons = "unknown", ["sparse_peers"]
    evidence["reasons"] = reasons
    return status, evidence


def _event(mmsi, prev, nxt, p, chash, snapshot, status, coverage, evidence):
    key = json.dumps([DETECTOR, DETECTOR_VERSION, chash, snapshot, [mmsi], prev[0]])
    ident = hashlib.sha256(key.encode()).hexdigest()[:32]
    points = [pt for pt in (prev[1], nxt[1] if nxt else None) if pt is not None]
    complete = nxt is not None and prev[1] is not None and nxt[1] is not None
    geometry = {"type": "MultiPoint", "coordinates": [[pt[1], pt[0]] for pt in points]} if complete else None
    limits = LIMITS if geometry else (LIMITS + " No single location: an endpoint position is missing or "
                                      "contradictory, or the gap is open.")
    return {
        "event_id": ident if status == "final" else None,
        "alert_id": ident if status != "final" else None,
        "schema_version": SCHEMA_VERSION, "detector": DETECTOR, "detector_version": DETECTOR_VERSION,
        "config_hash": chash, "source_snapshot": snapshot, "run_id": None, "participants": [mmsi],
        "window_start": _iso(prev[0]), "window_end": _iso(nxt[0]) if nxt else None,
        "event_date": _day(prev[0]), "geometry": geometry, "status": status,
        "coverage_status": coverage,
        "evidence_refs": [f"heard_at:{mmsi}:{prev[0]}"] + ([f"heard_at:{mmsi}:{nxt[0]}"] if nxt else []),
        "evidence": evidence, "triage_score": None, "limitations": limits,
        "observed_at": None, "emitted_at": None,
    }


def _finish(gaps, open_points, p, index, window_start, window_end, days, snapshot):
    chash = config_hash(p)
    events = []
    for mmsi, prev, nxt in gaps:
        coverage, evidence = _classify(mmsi, prev, nxt, p, index, window_start, window_end, days)
        events.append(_event(mmsi, prev, nxt, p, chash, snapshot, "final", coverage, evidence))
    for mmsi, last in open_points.items():
        event = censored_event(mmsi, last, p, chash, snapshot, window_end)
        if event is not None:
            events.append(event)
    events.sort(key=event_sort_key)
    return events


def censored_event(mmsi, last, p, chash, snapshot, window_end):
    """Silent from its last heard point until the data window ends: outcome unknown, or None."""
    if window_end - last[0] <= p["dark_gap_min_minutes"] * 60:
        return None
    return _event(mmsi, last, None, p, chash, snapshot, "censored", "unknown",
                  {"reasons": ["right_censored"], "silent_minutes_at_window_end":
                   (window_end - last[0]) / 60})


def event_sort_key(e):
    return (e["participants"], e["window_start"], e["status"])


def detect(receipts, cfg, *, window_start: int, window_end: int, available_days,
           source_snapshot: str | None = None) -> list[dict]:
    """Global-sort reference run over one bounded window.

    window_start/window_end bound the data actually loaded (UTC epoch seconds);
    available_days are the source dates with validated input. A day inside the window that is
    not available is an ingestion hole, never low traffic.
    """
    p = _params(cfg)
    receipts = list(receipts)
    index = _PeerIndex(int(p["coverage_bin_minutes"] * 60))
    index.add(receipts)
    gaps, last = [], {}
    for mmsi, points in _timeline(receipts).items():
        found, last[mmsi] = _gaps_from_points(mmsi, points, p["dark_gap_min_minutes"] * 60)
        gaps += found
    return _finish(gaps, last, p, index, window_start, window_end, set(available_days), source_snapshot)


def detect_chunked(chunks, cfg, *, window_start: int, window_end: int, available_days,
                   source_snapshot: str | None = None) -> list[dict]:
    """Same result from time-ordered, time-partitioned chunks (e.g. one per UTC day; a given second
    lives in exactly one chunk), carrying each MMSI's last
    heard point across chunk boundaries instead of globally sorting. Coverage is evaluated after
    all chunks are indexed, so a gap is never judged on a partial neighbourhood."""
    p = _params(cfg)
    index = _PeerIndex(int(p["coverage_bin_minutes"] * 60))
    gaps, carry = [], {}
    for chunk in chunks:
        chunk = list(chunk)
        index.add(chunk)
        for mmsi, points in _timeline(chunk).items():
            found, carry[mmsi] = _gaps_from_points(mmsi, points, p["dark_gap_min_minutes"] * 60, carry.get(mmsi))
            gaps += found
    return _finish(gaps, carry, p, index, window_start, window_end, set(available_days), source_snapshot)
