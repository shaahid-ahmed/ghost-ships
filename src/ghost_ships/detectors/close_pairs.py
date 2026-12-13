"""GS-07 bounded close-pair extraction: pure-Python reference implementation (T2).

Output is *candidate* sustained close-pair segments for human review. Proximity is
proximity: a candidate is not evidence of a transfer, and co-travel, fishing, pilot/tug work,
waiting and drifting remain plausible explanations (PLAN.md section 5, T2).

Pipeline, one window (normally one source day) at a time:

0. ``fix_from_position`` maps one GS-05 ``silver/positions`` row
   (docs/silver_positions_contract.md) onto a ``Fix``. A row outside the contract fails closed.
1. ``screen_fixes`` splits rows into eligible fixes and an audit list with a reason for every
   rejected row. The source rows are never deleted. A known SOG above the limit is rejected;
   a missing SOG is kept, because it can only produce an ``unknown`` contact.
2. ``candidate_pairs`` buckets fixes by (latitude band, longitude cell, time bin). Each fix
   queries every bucket that intersects the exact bounding box of its spherical cap of radius
   ``max_meters`` and its +/- ``time_tolerance_s`` interval. The covering is therefore
   conservative by construction at cell corners, at high latitudes, at the poles and across
   the antimeridian. ``tests/test_close_pairs.py`` checks it against brute force. Crowded
   buckets are compared in full: nothing is capped, sampled or truncated, and
   bucket-size/comparison counts are returned so skew stays visible.
3. ``exact_contacts`` applies the exact predicate (distinct MMSI, |dt| <= tolerance,
   haversine distance <= max_meters) and canonicalises each pair so ``mmsi_a < mmsi_b``.
   A contact is ``confident`` only when both SOGs are known and slow and neither fix has
   ``same_time_conflict``. Otherwise it is ``unknown``, with its reasons recorded. It is never
   promoted and never silently dropped.
4. ``stitch_contacts`` merges a pair's contacts using explicit report-time bounds, so the
   time tolerance is never counted as observed duration. A contact pairs two reports at
   ``lo <= hi``. Contacts are taken in ``hi`` order.
   - The gap before a new contact is ``new.hi - max(lo so far)``. That is an upper bound on
     how long each vessel went unobserved between the contacts.
   - A pair splits when that bound exceeds ``max_contact_gap_s``. Nothing is interpolated
     across a gap.
   - A segment's supported co-observation is ``[min hi, max lo]``, a lower bound on the time
     both vessels were observed. A segment is a ``candidate`` only when that supported span
     is at least ``min_span_s``; shorter ones are kept as ``below_min_span``.
   - ``start``/``end`` are the full evidence extent, ``min lo`` to ``max hi``.
   - Unknown contacts are stitched on a separate track into ``unknown`` segments. They can
     never extend or bridge a confident segment.
5. ``extract_window`` carries boundary state between windows. Every fix from this or earlier
   windows within the time tolerance of the window end is carried, so windows may be shorter
   than the tolerance. So is the last segment of each pair that a later contact could still
   extend (``open``, right-censored). Contiguous windows give the same segments as one pass.

Port context is ``unknown`` on every segment. The config policy is
``encounter_unknown_port_policy: retain_with_unknown_context``, and no port layer has been
acquired yet (GS-03: World Port Index blocked). Unknown is not the same as far from port.

The spatial cover is a latitude-band/longitude-cell grid rather than H3. The contract allows
"H3 or an equivalent conservative spatial cover", and ``h3_resolution`` is not used here.

``close_pairs_silver`` reads a persisted GS-05 ``silver/positions`` day with Spark and
``close_pairs_day`` runs this module over it; one real day has run on YARN (PR #54). The
close-pair search itself still runs on the Spark driver, not distributed.

Not yet done: stable event IDs, use of ``duplicate_multiplicity`` (it is validated but
unused: identical duplicate rows each count as contacts; supported span is unaffected),
port/anchorage confound flags, and more than one real day or region.
"""
from __future__ import annotations

import datetime
import math
import re
from collections import defaultdict
from dataclasses import dataclass, field, replace
from typing import Iterable, NamedTuple, Optional

from ghost_ships.common.geo import EARTH_M, haversine_m

# Relative inflation of the query radius so floating-point rounding can only add candidates.
_COVER_SLACK = 1e-9


class Fix(NamedTuple):
    mmsi: object  # str from the silver contract (never numeric); tests may use ints
    t: float  # seconds since epoch (AIS report time)
    lat: float
    lon: float
    sog: Optional[float]  # knots; None means not available
    row_id: object  # stable source-row reference, retained as evidence
    same_time_conflict: bool = False  # GS-05 flag: contradictory fixes at the same time
    source_snapshot: Optional[str] = None  # silver snapshot the row was read from


class Contact(NamedTuple):
    mmsi_a: int
    mmsi_b: int
    start: float
    end: float
    dist_m: float
    row_a: object
    row_b: object
    evidence: str = "confident"  # confident | unknown
    reasons: tuple = ()  # why unknown: sog_missing, same_time_conflict


@dataclass(frozen=True)
class Segment:
    mmsi_a: int
    mmsi_b: int
    start: float  # evidence extent: earliest report in any contact (min lo)
    end: float  # evidence extent: latest report in any contact (max hi)
    n_contacts: int
    max_gap_s: float
    min_dist_m: float
    max_dist_m: float
    status: str  # candidate | below_min_span | unknown | open
    evidence: str = "confident"  # confident | unknown (stitched separately, never mixed)
    unknown_reasons: tuple = ()
    port_context: str = "unknown"
    contact_rows: tuple = ()
    supported_start: float = 0.0  # min hi: both vessels observed at or before this
    supported_end: float = 0.0  # max lo: both vessels observed at or after this

    @property
    def supported_span_s(self) -> float:
        """Lower bound on co-observed duration; report-time tolerance never adds to it."""
        return max(0.0, self.supported_end - self.supported_start)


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


# --------------------------------------------------------------------------- contract

_UTC_ISO = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z\Z")
_HEX64 = re.compile(r"[0-9a-f]{64}\Z")
_MMSI = re.compile(r"[0-9]{9}\Z")
_DATE = re.compile(r"\d{4}-\d{2}-\d{2}\Z")
_SOURCE_FILE = re.compile(r"ais-\d{4}-\d{2}-\d{2}\.csv\.zst\Z")
# All 15 columns of docs/silver_positions_contract.md.
_REQUIRED = ("date", "source_date", "source_file", "source_sha256", "source_row_key",
             "source_snapshot", "schema_version", "mmsi", "event_time_utc", "longitude",
             "latitude", "sog_knots", "qc_flags", "same_time_conflict",
             "duplicate_multiplicity")


def _matches(pattern, value) -> bool:
    return isinstance(value, str) and pattern.match(value) is not None


def _check_source_day(source_date, source_file) -> None:
    """source_date and source_file must name the same real NOAA daily file.

    Deliberately NOT compared with event_time_utc: a source-day/timestamp mismatch is
    evidence to preserve for audit, not a contract violation.
    """
    if not _matches(_DATE, source_date) or not _matches(_SOURCE_FILE, source_file):
        raise ValueError("source_date/source_file must identify a NOAA daily source")
    try:
        datetime.date.fromisoformat(source_date)
    except ValueError:
        raise ValueError(f"source_date is not a real calendar day: {source_date!r}") from None
    if source_file != f"ais-{source_date}.csv.zst":
        raise ValueError(f"source_file {source_file!r} does not match source_date {source_date!r}")


def fix_from_position(rec: dict) -> Fix:
    """Map one silver/positions row (docs/silver_positions_contract.md) to a Fix.

    Fails closed on anything outside the contract instead of repairing it.
    """
    missing = [k for k in _REQUIRED if k not in rec]
    if missing:
        raise ValueError(f"silver position row missing {missing}")
    mmsi = rec["mmsi"]
    if not _matches(_MMSI, mmsi):
        raise ValueError(f"mmsi must be a nine-digit string, never numeric, got {mmsi!r}")
    for key in ("source_row_key", "source_snapshot", "source_sha256"):
        if not _matches(_HEX64, rec[key]):
            raise ValueError(f"{key} must be 64 lowercase hex characters")
    if not isinstance(rec["schema_version"], str) or not rec["schema_version"]:
        raise ValueError("schema_version must be a non-empty string")
    _check_source_day(rec["source_date"], rec["source_file"])
    flags = rec["qc_flags"]
    if not isinstance(flags, list) or not all(isinstance(x, str) for x in flags):
        raise ValueError("qc_flags must be a list of strings")
    mult = rec["duplicate_multiplicity"]
    if type(mult) is not int or mult < 1:
        raise ValueError("duplicate_multiplicity must be a positive integer")
    ts = rec["event_time_utc"]
    if not isinstance(ts, str) or not _UTC_ISO.match(ts):
        raise ValueError(f"event_time_utc must be canonical UTC ISO ...Z, got {ts!r}")
    if rec["date"] != ts[:10]:
        raise ValueError("date partition must equal the UTC date of event_time_utc")
    t = datetime.datetime.fromisoformat(ts[:-1]).replace(
        tzinfo=datetime.timezone.utc).timestamp()
    lat, lon = rec["latitude"], rec["longitude"]
    if not (_finite(lat) and _finite(lon)) or abs(lat) > 90 or abs(lon) > 180:
        raise ValueError("silver positions must carry valid latitude/longitude")
    sog = rec["sog_knots"]
    if sog is not None and not _finite(sog):
        raise ValueError("sog_knots must be a finite number or null")
    conflict = rec["same_time_conflict"]
    if type(conflict) is not bool:
        raise ValueError("same_time_conflict must be an explicit boolean")
    return Fix(mmsi, t, float(lat), float(lon), None if sog is None else float(sog),
               rec["source_row_key"], conflict, rec["source_snapshot"])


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
            eligible.append(f._replace(sog=None))  # unknown speed: unknown contacts only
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
        if (a.sog is not None and a.sog > p.max_knots) or \
                (b.sog is not None and b.sog > p.max_knots):
            continue  # known not slow; unscreened callers get the same rule
        reasons = []
        if a.sog is None or b.sog is None:
            reasons.append("sog_missing")
        if a.same_time_conflict or b.same_time_conflict:
            reasons.append("same_time_conflict")
        if b.mmsi < a.mmsi:
            a, b = b, a
        contacts.append(Contact(a.mmsi, b.mmsi, min(a.t, b.t), max(a.t, b.t), d,
                                a.row_id, b.row_id,
                                "unknown" if reasons else "confident", tuple(reasons)))
    profile = dict(profile, exact_contacts=len(contacts),
                   unknown_contacts=sum(c.evidence == "unknown" for c in contacts))
    return contacts, profile


# --------------------------------------------------------------------------- stitching

def _from_contact(c: Contact) -> Segment:
    # start/end of a Contact are its two report times (lo, hi).
    return Segment(c.mmsi_a, c.mmsi_b, c.start, c.end, 1, 0.0, c.dist_m, c.dist_m,
                   "pending", c.evidence, c.reasons, contact_rows=((c.row_a, c.row_b),),
                   supported_start=c.end, supported_end=c.start)


def _gap_bound(x: Segment, y: Segment) -> float:
    """Upper bound on either vessel's unobserved time between segment x and later item y."""
    return max(0.0, y.supported_start - x.supported_end)


def _order(s: Segment):
    return (s.supported_start, s.supported_end, s.start, s.end, repr(s.contact_rows))


def _merge(x: Segment, y: Segment) -> Segment:
    gap = _gap_bound(x, y)
    return replace(x, start=min(x.start, y.start), end=max(x.end, y.end),
                   n_contacts=x.n_contacts + y.n_contacts,
                   supported_start=min(x.supported_start, y.supported_start),
                   supported_end=max(x.supported_end, y.supported_end),
                   max_gap_s=max(x.max_gap_s, y.max_gap_s, gap),
                   min_dist_m=min(x.min_dist_m, y.min_dist_m),
                   max_dist_m=max(x.max_dist_m, y.max_dist_m),
                   unknown_reasons=tuple(sorted(set(x.unknown_reasons) | set(y.unknown_reasons))),
                   contact_rows=x.contact_rows + y.contact_rows)


def stitch_contacts(contacts, p: ClosePairParams, window_end: Optional[float] = None,
                    open_in: Iterable[Segment] = ()):
    """Merge each pair's contacts into segments; split when the gap bound exceeds the limit.

    Items are taken in ``hi`` order (``supported_start``). Carried segments always precede
    the current window's contacts, because every new contact has ``hi >= window_end`` of the
    previous window. With ``window_end``, the last segment of a pair that a later contact
    could still extend is marked ``open`` instead of being finalised.
    """
    by_pair = defaultdict(list)
    for s in open_in:
        by_pair[(s.mmsi_a, s.mmsi_b, s.evidence)].append(s)
    for c in contacts:  # confident and unknown evidence are separate tracks
        by_pair[(c.mmsi_a, c.mmsi_b, c.evidence)].append(_from_contact(c))
    # A later window's contact has hi >= window_end, so it can extend a segment only if
    # window_end - supported_end <= max_contact_gap_s.
    reach = None if window_end is None else window_end - p.max_contact_gap_s
    out = []
    for key in sorted(by_pair):
        acc, closed = None, []
        for s in sorted(by_pair[key], key=_order):
            if acc is not None and _gap_bound(acc, s) <= p.max_contact_gap_s:
                acc = _merge(acc, s)
            else:
                if acc is not None:
                    closed.append(acc)
                acc = s
        out += [_finalise(s, p, None) for s in closed]
        out.append(_finalise(acc, p, reach))  # only a pair's last segment can stay open
    return out


def _finalise(s: Segment, p: ClosePairParams, reach: Optional[float]) -> Segment:
    if reach is not None and s.supported_end >= reach:
        status = "open"
    elif s.evidence == "unknown":
        status = "unknown"  # proximity observed, slow/unambiguous not established
    elif s.supported_span_s >= p.min_span_s:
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
    # Carry every fix, from this window or earlier ones, still within tolerance of the next.
    tail = tuple(f for f in combined if f.t >= window_end - p.time_tolerance_s)
    carry_out = WindowCarry(window_end, tail, tuple(s for s in segs if s.status == "open"))
    profile = dict(profile, window_start=window_start, window_end=window_end,
                   audited_rows=len(audit), open_segments=len(carry_out.open_segments))
    return closed, carry_out, profile, audit
