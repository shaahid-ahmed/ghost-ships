"""GS-07 bounded close-pair extraction: pure-Python reference implementation (T2).

Output is *candidate* sustained close-pair segments for human review. Proximity is
proximity: a candidate is not evidence of a transfer, and co-travel, fishing, pilot/tug work,
waiting and drifting remain plausible explanations (PLAN.md section 5, T2).

Pipeline, one window (normally one source day) at a time:

1. ``screen_fixes`` splits rows into eligible slow fixes and an audit list with a reason for
   every rejected row. The source rows are never deleted.
2. ``candidate_pairs`` buckets fixes by (latitude band, longitude cell, time bin). Each fix
   queries every bucket that intersects the exact bounding box of its spherical cap of radius
   ``max_meters`` and its +/- ``time_tolerance_s`` interval. The covering is therefore
   conservative by construction at cell corners, at high latitudes, at the poles and across
   the antimeridian. ``tests/test_close_pairs.py`` checks it against brute force. Crowded
   buckets are compared in full: nothing is capped, sampled or truncated, and
   bucket-size/comparison counts are returned so skew stays visible.
3. ``exact_contacts`` applies the exact predicate (distinct MMSI, |dt| <= tolerance,
   haversine distance <= max_meters) and canonicalises each pair so ``mmsi_a < mmsi_b``.
4. ``stitch_contacts`` merges a pair's contacts when the unsupported gap between them is at
   most ``max_contact_gap_s``. It splits them otherwise and never interpolates across a gap.
   Segments spanning at least ``min_span_s`` become ``candidate``; shorter ones are kept as
   ``below_min_span``.
5. ``extract_window`` carries boundary state between windows: fixes within the tolerance of
   the window end, and segments that a later contact could still extend (``open``,
   right-censored). Running day by day gives the same segments as one pass over all days.

Port context is ``unknown`` on every segment. The config policy is
``encounter_unknown_port_policy: retain_with_unknown_context``, and no port layer has been
acquired yet (GS-03: World Port Index blocked). Unknown is not the same as far from port.

Not yet done: a Spark implementation, GS-05 lake/event-contract integration (stable event
IDs, schema adapters), port/anchorage confound flags, and any run on real AIS data.
"""
from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass, field, replace
from typing import Iterable, NamedTuple, Optional

from ghost_ships.common.geo import EARTH_M, haversine_m

# Relative inflation of the query radius so floating-point rounding can only add candidates.
_COVER_SLACK = 1e-9


class Fix(NamedTuple):
    mmsi: int
    t: float  # seconds since epoch (AIS report time)
    lat: float
    lon: float
    sog: Optional[float]  # knots; None means not available
    row_id: object  # stable source-row reference, retained as evidence


class Contact(NamedTuple):
    mmsi_a: int
    mmsi_b: int
    start: float
    end: float
    dist_m: float
    row_a: object
    row_b: object


@dataclass(frozen=True)
class Segment:
    mmsi_a: int
    mmsi_b: int
    start: float
    end: float
    n_contacts: int
    max_gap_s: float
    min_dist_m: float
    max_dist_m: float
    status: str  # candidate | below_min_span | open
    port_context: str = "unknown"
    contact_rows: tuple = ()


@dataclass(frozen=True)
class ClosePairParams:
    max_meters: float
    max_knots: float
    min_span_s: float
    time_tolerance_s: float
    max_contact_gap_s: float
    bin_s: float

    _KEYS = {
        "max_meters": ("encounter_max_meters", 1.0),
        "max_knots": ("encounter_max_knots", 1.0),
        "min_span_s": ("encounter_min_hours", 3600.0),
        "time_tolerance_s": ("encounter_time_tolerance_seconds", 1.0),
        "max_contact_gap_s": ("encounter_max_contact_gap_minutes", 60.0),
        "bin_s": ("encounter_candidate_bin_minutes", 60.0),
    }

    @classmethod
    def from_config(cls, cfg: dict) -> "ClosePairParams":
        """Read thresholds from config (configs/config.yaml); no defaults live in code."""
        values = {}
        for name, (key, scale) in cls._KEYS.items():
            if key not in cfg:
                raise ValueError(f"missing config key {key}")
            v = cfg[key]
            if isinstance(v, bool) or not isinstance(v, (int, float)) \
                    or not math.isfinite(v) or v <= 0:
                raise ValueError(f"{key} must be a positive finite number, got {v!r}")
            values[name] = v * scale
        return cls(**values)

    @property
    def radius_rad(self) -> float:
        return self.max_meters / EARTH_M

    @property
    def band_deg(self) -> float:
        """Latitude-band height: one query radius."""
        return math.degrees(self.radius_rad)


# --------------------------------------------------------------------------- screening

def _finite(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)


def screen_fixes(fixes: Iterable[Fix], p: ClosePairParams):
    """Return (eligible, audit). ``audit`` holds a (row_id, reason) entry for every rejected row."""
    eligible, audit = [], []
    for f in fixes:
        if not _finite(f.t):
            audit.append((f.row_id, "time_invalid"))
        elif not (_finite(f.lat) and _finite(f.lon)) or abs(f.lat) > 90 or abs(f.lon) > 180:
            audit.append((f.row_id, "position_invalid"))
        elif f.sog is None or not _finite(f.sog):
            audit.append((f.row_id, "sog_unknown"))
        elif f.sog < 0:
            audit.append((f.row_id, "sog_invalid"))
        elif f.sog > p.max_knots:
            audit.append((f.row_id, "sog_above_max"))
        else:
            eligible.append(f)
    return eligible, audit


# --------------------------------------------------------------------------- covering

class _Grid:
    def __init__(self, p: ClosePairParams):
        self.p = p
        self.band_deg = p.band_deg
        self.n_bands = max(1, math.ceil(180.0 / self.band_deg))
        self.r_rad = p.radius_rad * (1 + _COVER_SLACK)
        self.r_deg = math.degrees(self.r_rad)
        self.k_bins = math.ceil(p.time_tolerance_s / p.bin_s)
        self._n_lon = {}

    def band(self, lat: float) -> int:
        return min(self.n_bands - 1, max(0, math.floor((lat + 90.0) / self.band_deg)))

    def n_lon(self, b: int) -> int:
        n = self._n_lon.get(b)
        if n is None:
            lo = -90.0 + b * self.band_deg
            poleward = min(90.0, max(abs(lo), abs(lo + self.band_deg)))
            n = max(1, math.floor(360.0 * math.cos(math.radians(poleward)) / self.band_deg))
            self._n_lon[b] = n
        return n

    def lon_idx(self, b: int, lon: float) -> int:
        n = self.n_lon(b)
        return math.floor((lon + 180.0) / 360.0 * n) % n

    def tbin(self, t: float) -> int:
        return math.floor(t / self.p.bin_s)

    def home(self, f: Fix):
        b = self.band(f.lat)
        return b, self.lon_idx(b, f.lon), self.tbin(f.t)

    def query_cells(self, lat: float, lon: float):
        """Every (band, lon cell) intersecting the bounding box of the radius-r spherical cap."""
        b0 = self.band(max(-90.0, lat - self.r_deg))
        b1 = self.band(min(90.0, lat + self.r_deg))
        coslat = math.cos(math.radians(lat))
        full = abs(lat) + self.r_deg >= 90.0 or coslat <= math.sin(self.r_rad)
        dlon = 180.0 if full else math.degrees(math.asin(math.sin(self.r_rad) / coslat))
        cells = set()
        for b in range(b0, b1 + 1):
            n = self.n_lon(b)
            i0 = math.floor((lon - dlon + 180.0) / 360.0 * n)
            i1 = math.floor((lon + dlon + 180.0) / 360.0 * n)
            if full or i1 - i0 + 1 >= n:
                cells.update((b, i) for i in range(n))
            else:
                cells.update((b, i % n) for i in range(i0, i1 + 1))
        return cells


def _hist(sizes):
    hist = defaultdict(int)
    for s in sizes:
        hist[1 << max(0, s - 1).bit_length()] += 1  # bucket counts by power-of-two upper bound
    return dict(sorted(hist.items()))


def candidate_pairs(fixes, p: ClosePairParams, prior_from: Optional[int] = None):
    """Return (index pairs i<j, profile). Complete: no bucket is capped or sampled.

    When ``prior_from`` is set, fixes at index >= prior_from are carried context from an
    earlier window, and pairs made only of carried fixes are skipped (that window already
    emitted them).
    """
    grid = _Grid(p)
    buckets = defaultdict(list)
    for i, f in enumerate(fixes):
        buckets[grid.home(f)].append(i)
    pairs, comparisons = [], 0
    k = grid.k_bins
    for i, f in enumerate(fixes):
        tb = grid.tbin(f.t)
        for (b, li) in grid.query_cells(f.lat, f.lon):
            for dt in range(-k, k + 1):
                for j in buckets.get((b, li, tb + dt), ()):
                    comparisons += 1
                    if j <= i:
                        continue
                    if prior_from is not None and i >= prior_from:
                        continue
                    pairs.append((i, j))
    sizes = {key: len(v) for key, v in buckets.items()}
    max_key = max(sizes, key=sizes.get) if sizes else None
    profile = {
        "n_fixes": len(fixes),
        "n_buckets": len(buckets),
        "max_bucket_size": sizes[max_key] if max_key else 0,
        "max_bucket_key": max_key,
        "bucket_size_hist": _hist(sizes.values()),
        "comparisons": comparisons,
        "candidate_pairs": len(pairs),
        "time_bins_each_side": k,
    }
    return pairs, profile


def exact_contacts(fixes, p: ClosePairParams, prior_from: Optional[int] = None):
    """Apply the exact predicate to the covering's candidates. Input should be screened."""
    pairs, profile = candidate_pairs(fixes, p, prior_from)
    contacts = []
    for i, j in pairs:
        a, b = fixes[i], fixes[j]
        if a.mmsi == b.mmsi or abs(a.t - b.t) > p.time_tolerance_s:
            continue
        d = haversine_m(a.lat, a.lon, b.lat, b.lon)
        if d > p.max_meters:
            continue
        if b.mmsi < a.mmsi:
            a, b = b, a
        contacts.append(Contact(a.mmsi, b.mmsi, min(a.t, b.t), max(a.t, b.t), d,
                                a.row_id, b.row_id))
    profile = dict(profile, exact_contacts=len(contacts))
    return contacts, profile


# --------------------------------------------------------------------------- stitching

def _from_contact(c: Contact) -> Segment:
    return Segment(c.mmsi_a, c.mmsi_b, c.start, c.end, 1, 0.0, c.dist_m, c.dist_m,
                   "pending", contact_rows=((c.row_a, c.row_b),))


def _merge(x: Segment, y: Segment) -> Segment:
    gap = max(0.0, y.start - x.end)
    return replace(x, end=max(x.end, y.end), n_contacts=x.n_contacts + y.n_contacts,
                   max_gap_s=max(x.max_gap_s, y.max_gap_s, gap),
                   min_dist_m=min(x.min_dist_m, y.min_dist_m),
                   max_dist_m=max(x.max_dist_m, y.max_dist_m),
                   contact_rows=x.contact_rows + y.contact_rows)


def stitch_contacts(contacts, p: ClosePairParams, window_end: Optional[float] = None,
                    open_in: Iterable[Segment] = ()):
    """Merge each pair's contacts into segments; split on gaps over ``max_contact_gap_s``.

    With ``window_end``, a segment that a contact from the next window could still extend
    is marked ``open`` instead of being finalised. ``open_in`` holds open segments carried in
    from the previous window.
    """
    by_pair = defaultdict(list)
    for s in open_in:
        by_pair[(s.mmsi_a, s.mmsi_b)].append(s)
    for c in contacts:
        by_pair[(c.mmsi_a, c.mmsi_b)].append(_from_contact(c))
    # A later window's contact starts no earlier than window_end - tolerance.
    reach = None if window_end is None else window_end - p.time_tolerance_s - p.max_contact_gap_s
    out = []
    for key in sorted(by_pair):
        items = sorted(by_pair[key], key=lambda s: (s.start, s.end))
        acc = None
        for s in items:
            if acc is not None and s.start - acc.end <= p.max_contact_gap_s:
                acc = _merge(acc, s)
            else:
                if acc is not None:
                    out.append(acc)
                acc = s
        out.append(acc)
    return [_finalise(s, p, reach) for s in out]


def _finalise(s: Segment, p: ClosePairParams, reach: Optional[float]) -> Segment:
    if reach is not None and s.end >= reach:
        status = "open"
    elif s.end - s.start >= p.min_span_s:
        status = "candidate"
    else:
        status = "below_min_span"
    return replace(s, status=status)


# --------------------------------------------------------------------------- windows

@dataclass(frozen=True)
class WindowCarry:
    next_start: float
    tail_fixes: tuple = ()
    open_segments: tuple = field(default_factory=tuple)

    @classmethod
    def empty(cls, start: float) -> "WindowCarry":
        return cls(next_start=start)


def extract_window(fixes, p: ClosePairParams, window_start: float, window_end: float,
                   carry: Optional[WindowCarry]):
    """Process one half-open window [window_start, window_end).

    Returns (closed_segments, carry_out, profile, audit). ``carry_out`` feeds the next
    contiguous window. Its ``open_segments`` are right-censored: at the end of the run they
    are reported as open, never silently finalised or dropped.
    """
    if not window_end > window_start:
        raise ValueError("window_end must be after window_start")
    carry = carry or WindowCarry.empty(window_start)
    if carry.next_start != window_start:
        raise ValueError(f"carry is for window starting {carry.next_start}, "
                         f"not {window_start}; windows must be contiguous")
    fixes = list(fixes)
    for f in fixes:
        if _finite(f.t) and not (window_start <= f.t < window_end):
            raise ValueError(f"fix {f.row_id!r} at t={f.t} is outside window "
                             f"[{window_start}, {window_end})")
    eligible, audit = screen_fixes(fixes, p)
    combined = eligible + list(carry.tail_fixes)
    contacts, profile = exact_contacts(combined, p, prior_from=len(eligible))
    segs = stitch_contacts(contacts, p, window_end, carry.open_segments)
    closed = [s for s in segs if s.status != "open"]
    tail = tuple(f for f in eligible if f.t >= window_end - p.time_tolerance_s)
    carry_out = WindowCarry(window_end, tail, tuple(s for s in segs if s.status == "open"))
    profile = dict(profile, window_start=window_start, window_end=window_end,
                   audited_rows=len(audit), open_segments=len(carry_out.open_segments))
    return closed, carry_out, profile, audit
