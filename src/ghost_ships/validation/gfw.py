"""GFW (Global Fishing Watch) API access and bounded normalized agreement.

GS-04 scope: authenticated read access, dataset versions, pagination, US-EEZ filtering
and MMSI (``ssvid``) identity mapping. Stdlib only (urllib); every network call takes an
injectable ``opener`` so tests never touch the network.

GS-10 requires an upstream versioned comparable population. Helpers check dated
identity, interval overlap, one-to-one assignment and separate denominators. Agreement
with algorithmic events must not be called precision or ground truth. A missing token,
refused access or empty overlap is BLOCKED / not applicable, never a negative label.
"""
from __future__ import annotations

import datetime
import http.client
import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable, Iterable

BASE_URL = "https://gateway.api.globalfishingwatch.org"
# Cloudflare in front of the API rejects generic client signatures (error 1010,
# observed 2026-11-23 with the default urllib/curl User-Agent), so always send our own.
USER_AGENT = "ghost-ships-gs04-probe/0.2 (NYU CS-GY 6513 course project)"

# Datasets are pinned to an explicit version: ``:latest`` moved from v4 to v5 on 2026-10-21
# (GFW release notes), so an alias would let a rerun change data under a frozen setting.
# ``fetch_all(expected_version=...)`` fails if the response metadata reports anything else.
PINNED_VERSION = "v5.0"
GAPS_BASE = "public-global-gaps-events"
# GFW documentation spells the encounters dataset both ways; the probe records which works.
ENCOUNTER_BASES = ("public-global-encounters-events", "public-global-encounter-events")
PORT_VISITS_BASE = "public-global-port-visits-events"


def pinned(base: str, version: str = PINNED_VERSION) -> str:
    """``public-global-gaps-events`` + ``v5.0`` -> ``public-global-gaps-events:v5.0``."""
    return f"{base}:{version}"


GAPS_DATASET = pinned(GAPS_BASE)
ENCOUNTER_DATASETS = tuple(pinned(b) for b in ENCOUNTER_BASES)
PORT_VISITS_DATASET = pinned(PORT_VISITS_BASE)
# Vessel identity is pinned too: GFW's key-concepts page lists
# public-global-vessel-identity:v5.0 as the current explicit version.
VESSEL_IDENTITY_BASE = "public-global-vessel-identity"
VESSEL_IDENTITY_DATASET = pinned(VESSEL_IDENTITY_BASE)

Opener = Callable[..., Any]


class GFWError(RuntimeError):
    """The request failed for a reason other than refused access (bad request, 5xx, network)."""


class GFWHTTPError(GFWError):
    """A non-access HTTP error; ``code`` lets callers tell "no such dataset" from the rest."""
    def __init__(self, code: int, message: str):
        super().__init__(message)
        self.code = code


class GFWBlocked(GFWError):
    """Access is refused (no token, 401/403, Cloudflare block). Record BLOCKED, never zero."""


def gfw_token() -> str | None:
    """Read the process environment only; this does not load a .env file."""
    return os.environ.get("GFW_TOKEN") or None


# --------------------------------------------------------------------------- HTTP
def _request(path: str, params: list[tuple[str, Any]], token: str | None,
             opener: Opener | None = None, timeout: float = 60.0
             ) -> tuple[dict, dict]:
    """GET ``BASE_URL + path`` and return (json payload, lower-cased response headers)."""
    if not token:
        raise GFWBlocked("GFW_TOKEN is not set in the process environment")
    opener = opener or urllib.request.urlopen
    url = f"{BASE_URL}{path}?{urllib.parse.urlencode(params)}"
    req = urllib.request.Request(url, method="GET", headers={
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "User-Agent": USER_AGENT,
    })
    try:
        with opener(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8")
            headers = {k.lower(): v for k, v in dict(resp.headers or {}).items()}
    except urllib.error.HTTPError as e:
        detail = (e.read() or b"").decode("utf-8", "replace")[:500]
        if e.code in (401, 403):
            raise GFWBlocked(f"HTTP {e.code}: {detail}") from e
        raise GFWHTTPError(e.code, f"HTTP {e.code}: {detail}") from e
    except urllib.error.URLError as e:
        raise GFWError(f"network error: {e.reason}") from e
    except (OSError, http.client.HTTPException) as e:   # timeout, reset, truncated body
        raise GFWError(f"network error: {e!r}") from e
    try:
        return json.loads(body), headers
    except json.JSONDecodeError as e:
        raise GFWError(f"response is not JSON: {body[:200]!r}") from e


def events_params(datasets: Iterable[str], start: str | None = None, end: str | None = None,
                  limit: int = 100, offset: int = 0,
                  vessels: Iterable[str] | None = None) -> list[tuple[str, Any]]:
    """v3 array syntax: datasets[0]=..., vessels[0]=...; ``end`` is exclusive."""
    params: list[tuple[str, Any]] = [("limit", limit), ("offset", offset)]
    params += [(f"datasets[{i}]", d) for i, d in enumerate(datasets)]
    params += [(f"vessels[{i}]", v) for i, v in enumerate(vessels or [])]
    if start:
        params.append(("start-date", start))
    if end:
        params.append(("end-date", end))
    return params


def get_events(token: str | None, datasets: Iterable[str], start: str | None = None,
               end: str | None = None, limit: int = 100, offset: int = 0,
               vessels: Iterable[str] | None = None,
               opener: Opener | None = None) -> tuple[dict, dict]:
    """One page of GET /v3/events."""
    return _request("/v3/events", events_params(datasets, start, end, limit, offset, vessels),
                    token, opener)


def dataset_versions(payload: dict, headers: dict | None = None) -> list[str]:
    """Resolved dataset versions (``:latest`` is only an alias) from metadata or x-datasets."""
    found: list[str] = []
    meta = payload.get("metadata") or {}
    if not isinstance(meta, dict):
        raise GFWError(f"malformed 'metadata': {type(meta).__name__}, expected an object")
    listed = meta.get("datasets") or []
    if not isinstance(listed, list):
        raise GFWError(f"malformed 'metadata.datasets': {type(listed).__name__}, expected a list")
    for d in listed:
        if not isinstance(d, str):                  # never silently drop a reported identity
            raise GFWError(f"malformed 'metadata.datasets' entry: {d!r}")
        if d not in found:
            found.append(d)
    header = (headers or {}).get("x-datasets")
    if header:
        for d in str(header).split(","):
            d = d.strip()
            if d and d not in found:
                found.append(d)
    return found


EVENT_WALK_CHECKS = ("entries_is_list", "integer_total_stable", "contiguous_offsets",
                     "running_count_le_total", "finished_walk_count_equals_total")
SEARCH_WALK_CHECKS = ("entries_is_list", "integer_total_stable", "no_empty_page_with_cursor",
                      "no_repeated_cursor", "running_count_le_total",
                      "finished_search_count_equals_total")
IDENTITY_CHECK = "exact_dataset_identity_every_page"


def _version_ok(reported: str, expected: str) -> bool:
    return reported.rsplit(":", 1)[-1] == expected


def check_resolved(requested: str, reported: list[str], expected_version: str) -> None:
    """Fail closed unless the response names exactly the dataset that was requested.

    The requested identifier must itself carry ``expected_version``; the response must report
    at least one dataset (metadata or ``x-datasets``), and every one must equal the requested
    identifier: same dataset AND same version. A gaps request answered with port-visits
    metadata, or with no version at all, is an error, not a pass.
    """
    if not _version_ok(requested, expected_version):
        raise GFWError(f"requested {requested} is not pinned to {expected_version}")
    if not reported:
        raise GFWError(f"{requested}: response reported no dataset/version; "
                       f"the {expected_version} pin cannot be verified")
    wrong = [v for v in reported if v != requested]
    if wrong:
        raise GFWError(f"{requested}: response resolved {wrong}, not the requested dataset")


def fetch_all(token: str | None, dataset: str, start: str, end: str,
              page_size: int = 100, max_pages: int = 50,
              expected_version: str | None = None,
              opener: Opener | None = None) -> dict:
    """Follow ``nextOffset`` until it is null, failing closed on anything inconsistent.

    - every page must carry an ``entries`` list and an integer ``total`` that never changes;
    - pages must be contiguous: each ``nextOffset`` must equal ``offset`` + the entries on that
      page (no skipped range, no empty page that still points onward), and the running count
      may never exceed ``total`` -- so a capped walk is a true prefix, not a sample with holes;
    - when the walk ends on its own, the entries collected must equal ``total``;
    - ``complete`` is False only when ``max_pages`` stopped the walk (a capped run is never
      reported as the whole population);
    - duplicate event IDs are counted and reported, not hidden;
    - with ``expected_version``, every page must report exactly ``dataset`` (same dataset
      AND version) and nothing else; a page reporting none is an error (see ``check_resolved``).
    """
    entries: list[dict] = []
    versions: list[str] = []
    offset, pages, total = 0, 0, None
    while offset is not None and pages < max_pages:
        payload, headers = get_events(token, [dataset], start, end, page_size, offset,
                                      opener=opener)
        page = payload.get("entries")
        if not isinstance(page, list):
            raise GFWError(f"malformed page at offset {offset}: 'entries' is not a list")
        t = payload.get("total")
        if not isinstance(t, int) or isinstance(t, bool) or t < 0:
            raise GFWError(f"malformed page at offset {offset}: 'total' is {t!r}")
        if total is not None and t != total:
            raise GFWError(f"total changed during the walk ({total} -> {t}); data moved underneath")
        total = t
        entries.extend(page)
        if len(entries) > total:
            raise GFWError(f"pagination returned {len(entries)} entries, more than total={total}")
        page_versions = dataset_versions(payload, headers)
        if expected_version is not None:            # every page, not just the walk as a whole
            check_resolved(dataset, page_versions, expected_version)
        for v in page_versions:
            if v not in versions:
                versions.append(v)
        nxt = payload.get("nextOffset")
        if nxt is not None and (not isinstance(nxt, int) or isinstance(nxt, bool)
                                or nxt != offset + len(page) or not page):
            raise GFWError(f"pagination not contiguous (offset={offset}, entries on page="
                           f"{len(page)}, nextOffset={nxt!r})")
        offset = nxt
        pages += 1
    complete = offset is None
    if complete and len(entries) != total:
        raise GFWError(f"inconsistent pagination: walk ended with {len(entries)} entries "
                       f"but total={total}")
    if expected_version is not None:
        check_resolved(dataset, versions, expected_version)
    ids = [e.get("id") for e in entries]
    real = [i for i in ids if i not in (None, "")]
    return {"dataset": dataset, "entries": entries, "total": total, "pages": pages,
            "complete": complete, "versions": versions,
            "duplicate_ids": len(real) - len(set(real)), "missing_ids": len(ids) - len(real),
            "checks_enforced": list(EVENT_WALK_CHECKS)
                               + ([IDENTITY_CHECK] if expected_version is not None else [])}


def search_vessel(token: str | None, query: str,
                  dataset: str = VESSEL_IDENTITY_DATASET, limit: int = 50,
                  since: str | None = None,
                  opener: Opener | None = None) -> dict:
    """One page of GET /v3/vessels/search (``since`` = the next-page token GFW returned)."""
    return _search_page(token, query, dataset, limit, since, opener)[0]


def _search_page(token, query, dataset, limit, since, opener) -> tuple[dict, dict]:
    params: list[tuple[str, Any]] = [("query", query), ("datasets[0]", dataset), ("limit", limit)]
    if since:
        params.append(("since", since))
    return _request("/v3/vessels/search", params, token, opener)


def _entry_key(e: Any) -> str:
    """Identity of a vessel-search entry for duplicate counting (its id, else its content)."""
    if isinstance(e, dict) and e.get("id"):
        return f"id:{e['id']}"
    return "json:" + json.dumps(e, sort_keys=True, default=str)


def search_vessel_all(token: str | None, query: str,
                      dataset: str = VESSEL_IDENTITY_DATASET, limit: int = 50,
                      max_pages: int = 20, expected_version: str | None = None,
                      opener: Opener | None = None) -> dict:
    """Every page of a vessel search, following the ``since`` token, failing closed.

    - every page must carry an ``entries`` list and the same integer ``total``;
    - the walk is complete only when GFW sends no further ``since`` token AND the entries
      collected equal ``total``; an empty page that still carries a token, or a final count
      that differs from ``total``, is an error (never a completed "no match" search);
    - a repeated token is an error; the running count may never exceed ``total``;
      ``max_pages`` stopping the walk gives ``complete: False``;
    - with ``expected_version``, every page must report exactly ``dataset`` (see
      ``check_resolved``); ``x-deprecated-dataset`` headers are recorded.
    """
    entries: list[dict] = []
    versions: list[str] = []
    deprecated: list[str] = []
    token_seen: set[str] = set()
    since, pages, total = None, 0, None
    while pages < max_pages:
        payload, headers = _search_page(token, query, dataset, limit, since, opener)
        if headers.get("x-deprecated-dataset") and headers["x-deprecated-dataset"] not in deprecated:
            deprecated.append(headers["x-deprecated-dataset"])
        page = payload.get("entries")
        if not isinstance(page, list):
            raise GFWError(f"malformed vessel-search page for {query!r}: 'entries' is not a list")
        t = payload.get("total")
        if not isinstance(t, int) or isinstance(t, bool) or t < 0:
            raise GFWError(f"malformed vessel-search page for {query!r}: 'total' is {t!r}")
        if total is not None and t != total:
            raise GFWError(f"vessel-search total changed for {query!r} ({total} -> {t})")
        total = t
        entries.extend(page)
        if len(entries) > total:
            raise GFWError(f"vessel search for {query!r} returned {len(entries)} entries, "
                           f"more than total={total}")
        page_versions = dataset_versions(payload, headers)
        if expected_version is not None:            # every page, not just the search as a whole
            check_resolved(dataset, page_versions, expected_version)
        for v in page_versions:
            if v not in versions:
                versions.append(v)
        pages += 1
        nxt = payload.get("since")
        if nxt is not None and not isinstance(nxt, str):
            raise GFWError(f"malformed vessel-search cursor for {query!r}: {nxt!r}")
        if nxt and not page:
            raise GFWError(f"vessel-search page for {query!r} was empty but carried a cursor "
                           f"({len(entries)} of {total} collected)")
        if not nxt:
            if len(entries) != total:
                raise GFWError(f"vessel search for {query!r} ended with {len(entries)} entries "
                               f"but total={total}")
            if expected_version is not None:
                check_resolved(dataset, versions, expected_version)
            return _search_result(entries, total, pages, True, versions, deprecated,
                                  expected_version)
        if nxt in token_seen:
            raise GFWError(f"vessel-search pagination repeated its token for {query!r}")
        token_seen.add(nxt)
        since = nxt
    if expected_version is not None:
        check_resolved(dataset, versions, expected_version)
    return _search_result(entries, total, pages, False, versions, deprecated, expected_version)


def _search_result(entries, total, pages, complete, versions, deprecated, expected_version):
    keys = [_entry_key(e) for e in entries]
    return {"entries": entries, "total": total, "pages": pages, "complete": complete,
            "versions": versions, "deprecated": deprecated,
            "duplicate_entries": len(keys) - len(set(keys)),
            "checks_enforced": list(SEARCH_WALK_CHECKS)
                               + ([IDENTITY_CHECK] if expected_version is not None else [])}


_GFW_TS = re.compile(r"^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2}(?:\.\d+)?)"
                     r"\s*(UTC|Z|[+-]\d{2}:\d{2})$")


def _gfw_time(v: Any) -> datetime.datetime | None:
    """Parse a GFW transmission timestamp into an aware UTC datetime, or None if unusable.

    Accepts '2012-05-25 15:16:29 UTC' (GFW's documented format) and ISO 8601 with 'Z' or an
    explicit offset, converting offsets to UTC. Anything else -- missing, date-only, no time
    zone, or garbage -- is None (undated), never compared as raw text.
    """
    if not isinstance(v, str):
        return None
    m = _GFW_TS.match(v.strip())
    if not m:
        return None
    day, clock, zone = m.groups()
    zone = "+00:00" if zone in ("UTC", "Z") else zone
    try:
        return datetime.datetime.fromisoformat(f"{day}T{clock}{zone}").astimezone(datetime.timezone.utc)
    except ValueError:
        return None


def dated_identity_match(entries: list[dict], mmsi: str, start: str, end: str) -> str:
    """Classify a vessel search against one MMSI and a UTC window [start, end).

    Only ``selfReportedInfo[]`` records count: they are the AIS broadcasts (``ssvid`` = MMSI)
    with ``transmissionDateFrom``/``transmissionDateTo``. Registry arrays are not broadcasts.

    - ``dated_match``: a record with this ssvid transmitting during the window: From < end and
      To > start (a record ending exactly at the window's start does not count);
    - ``ssvid_undated``: no dated match, and at least one record with this ssvid has a missing,
      unparseable or inverted (From after To) date range -- the outcome is unknown;
    - ``ssvid_outside_window``: every record with this ssvid is properly dated and none covers
      the window (e.g. a 2012-13 record for a 2024 sample);
    - ``no_ssvid_match``: no self-reported record carries this ssvid.
    """
    utc = datetime.timezone.utc
    lo = datetime.datetime.fromisoformat(start).replace(tzinfo=utc)
    hi = datetime.datetime.fromisoformat(end).replace(tzinfo=utc)
    seen_ssvid = undated = False
    for e in entries:
        recs = e.get("selfReportedInfo") if isinstance(e, dict) else None
        if recs is not None and not isinstance(recs, list):
            raise GFWError(f"malformed 'selfReportedInfo' for {mmsi!r}: "
                           f"{type(recs).__name__}, expected a list")
        for rec in (recs or []):
            if not isinstance(rec, dict):
                raise GFWError(f"malformed 'selfReportedInfo' record for {mmsi!r}: {rec!r}")
            if str(rec.get("ssvid", "")) != str(mmsi):
                continue
            seen_ssvid = True
            a = _gfw_time(rec.get("transmissionDateFrom"))
            b = _gfw_time(rec.get("transmissionDateTo"))
            if a is None or b is None or a > b:     # missing, unparseable or inverted range
                undated = True
                continue
            if a < hi and b > lo:                   # some transmission inside [lo, hi)
                return "dated_match"
    if undated:
        return "ssvid_undated"
    return "ssvid_outside_window" if seen_ssvid else "no_ssvid_match"


def identity_outcome(search: dict, mmsi: str, start: str, end: str) -> str:
    """Outcome for one MMSI from a ``search_vessel_all`` result. A search stopped by the page
    cap can still prove a dated match, but anything else from it is ``inconclusive_capped``:
    the missing pages could hold the record."""
    outcome = dated_identity_match(search["entries"], mmsi, start, end)
    if outcome != "dated_match" and not search.get("complete"):
        return "inconclusive_capped"
    return outcome


# ------------------------------------------------------------------ event helpers
def eez_ids(event: dict) -> set[str]:
    """EEZ region IDs GFW attached to the event (a list; border events can carry several)."""
    return {str(r) for r in ((event.get("regions") or {}).get("eez") or [])}


def in_eez(event: dict, ids: Iterable[str]) -> bool:
    """Location by GFW region label, never by vessel flag (a flag is registration, not place)."""
    return bool(eez_ids(event) & {str(i) for i in ids})


def _event_time(event: dict, key: str) -> datetime.datetime | None:
    return _gfw_time(event.get(key))


def _day(d: str) -> datetime.datetime:
    return datetime.datetime.fromisoformat(d).replace(tzinfo=datetime.timezone.utc)


def window_position(event: dict, start: str, end: str) -> str:
    """Where an event sits relative to the UTC window [start, end), using parsed UTC times.

    ``starts_inside`` | ``spans_window`` (began before, still open at the end, or no end)
    | ``ended_inside`` (began before, ended inside) | ``outside`` | ``time_unparseable``
    | ``time_inverted`` (end before start).
    """
    lo, hi = _day(start), _day(end)
    s = _event_time(event, "start")
    if s is None:
        return "time_unparseable"
    raw_end = event.get("end")
    e = _event_time(event, "end")
    if raw_end not in (None, "") and e is None:
        return "time_unparseable"
    if e is not None and e < s:                     # ends before it starts: not placeable
        return "time_inverted"
    if lo <= s < hi:
        return "starts_inside"
    if s < lo:
        if e is None or e >= hi:
            return "spans_window"
        if e > lo:
            return "ended_inside"
    return "outside"


def starts_in_window(event: dict, start: str, end: str) -> bool:
    """True if the event starts inside the UTC window [start, end); ``end`` is exclusive."""
    return window_position(event, start, end) == "starts_inside"


def spans_window(event: dict, start: str, end: str) -> bool:
    """True if the event began before ``start`` and had not ended by ``end``."""
    return window_position(event, start, end) == "spans_window"


def vessel_type(event: dict) -> str | None:
    return (event.get("vessel") or {}).get("type")


def is_gear(event: dict) -> bool:
    """GFW labels fishing gear (buoys, nets) as type 'gear'; these are not vessels."""
    return vessel_type(event) == "gear"


def ssvid(event: dict) -> str | None:
    """GFW's ssvid is the broadcast MMSI."""
    v = (event.get("vessel") or {}).get("ssvid")
    return str(v) if v not in (None, "") else None


def partner_ssvid(event: dict) -> str | None:
    """The second participant of an encounter: ``encounter.vessel.ssvid`` (GFW events API)."""
    v = ((event.get("encounter") or {}).get("vessel") or {}).get("ssvid")
    return str(v) if v not in (None, "") else None


def participant_ssvids(event: dict) -> list[str]:
    """Distinct MMSIs of every participant: the vessel, plus the encounter partner if any."""
    out: list[str] = []
    for m in (ssvid(event), partner_ssvid(event)):
        if m and m not in out:
            out.append(m)
    return out


# ----------------------------------------------------------------------- GS-10
def resolve_identity(records, start, end, *, complete):
    """Resolve one participant from complete (MMSI, first, last) epoch records.

    Require one record spanning the closed event interval. Unknown dates or
    competing overlapping identities make the mapping unavailable.
    """
    import math

    if complete is not True or not all(map(math.isfinite, (start, end))) or end < start:
        return None
    overlapping = set()
    covered = False
    for mmsi, first, last in records:
        if first is None or last is None:
            return None
        if not math.isfinite(first) or not math.isfinite(last) or last < first:
            return None
        if first > end or last < start:
            continue
        if not isinstance(mmsi, str) or not mmsi.isascii() or not mmsi.isdigit() or len(mmsi) != 9:
            return None
        overlapping.add(mmsi)
        if first <= start and last >= end:
            covered = True
    return overlapping.pop() if covered and len(overlapping) == 1 else None


def _eligible(rows):
    import math

    unique = {}
    eligible = {}
    for row in rows:
        key = row["id"]
        if not isinstance(key, str) or not key.strip():
            raise ValueError("Missing event ID")
        if key in unique and unique[key] != row:
            raise ValueError("Conflicting duplicate event ID")
        unique[key] = row
        if row["identity_valid"] is not True:
            continue
        ids = row["participants"]
        required = {"gap": 1, "encounter": 2}[row["kind"]]
        if len(ids) != required or len(set(ids)) != required or any(
            not isinstance(m, str) or len(m) != 9 or not m.isascii() or not m.isdigit()
            for m in ids
        ):
            raise ValueError("Invalid participant set")
        if not all(math.isfinite(row[k]) for k in ("start", "end", "lat", "lon")):
            raise ValueError("Nonfinite event coordinates or times")
        if row["end"] < row["start"] or abs(row["lat"]) > 90 or abs(row["lon"]) > 180:
            raise ValueError("Invalid interval or position")
        eligible[key] = row
    return eligible, len(unique) - len(eligible), len(rows) - len(unique)


def agreement(ours, gfw, *, time_tolerance_minutes=None, max_distance_km=None):
    """Maximum one-to-one overlap on bounded, prefiltered Global Fishing Watch frames.

    Callers verify comparability and dated identity upstream. Times are epoch seconds.
    """
    import math
    from collections import deque
    from ghost_ships.common.geo import haversine_m

    if time_tolerance_minutes is None or max_distance_km is None:
        raise NotImplementedError("Raw identity resolution requires normalized inputs and tolerances")
    for value in (time_tolerance_minutes, max_distance_km):
        if not math.isfinite(value) or value < 0:
            raise ValueError("Invalid tolerance")
    project, excluded, duplicates = _eligible(ours)
    reference, ref_excluded, ref_duplicates = _eligible(gfw)
    edges = {}
    for key, a in project.items():
        edges[key] = []
        for other in sorted(reference):
            b = reference[other]
            if a["kind"] != b["kind"] or set(a["participants"]) != set(b["participants"]):
                continue
            if max(a["start"], b["start"]) - min(a["end"], b["end"]) > time_tolerance_minutes * 60:
                continue
            if haversine_m(a["lat"], a["lon"], b["lat"], b["lon"]) <= max_distance_km * 1000:
                edges[key].append(other)

    # Augment along alternating paths so an early tie cannot cost a later match.
    pairs = {}
    owner = {}
    for root in sorted(project):
        queue = deque([root])
        parent = {}
        while queue:
            key = queue.popleft()
            for other in edges[key]:
                if other in parent:
                    continue
                parent[other] = key
                if other in owner:
                    queue.append(owner[other])
                    continue
                while other is not None:
                    key = parent[other]
                    previous = pairs.get(key)
                    pairs[key] = other
                    owner[other] = key
                    other = previous
                queue.clear()
                break
    count = len(pairs)
    available = bool(project and reference)
    return dict(matched=count, pairs=pairs, project_eligible=len(project),
                reference_eligible=len(reference), project_excluded=excluded,
                reference_excluded=ref_excluded, project_duplicates=duplicates,
                reference_duplicates=ref_duplicates, project_unmatched=len(project)-count,
                reference_unmatched=len(reference)-count,
                project_fraction=count / len(project) if available else None,
                reference_fraction=count / len(reference) if available else None)
