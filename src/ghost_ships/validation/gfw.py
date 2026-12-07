"""GFW (Global Fishing Watch) API access for the GS-04 probe, plus the GS-10 matcher stub.

GS-04 scope: authenticated read access, dataset versions, pagination, US-EEZ filtering
and MMSI (``ssvid``) identity mapping. Stdlib only (urllib); every network call takes an
injectable ``opener`` so tests never touch the network.

GS-10 scope (not implemented here): versioned comparable population, time-valid identity
mapping, interval overlap, one-to-one assignment, and separate denominators. Agreement
with algorithmic events must not be called precision or ground truth. A missing token,
refused access or empty overlap is BLOCKED / not applicable, never a negative label.
"""
from __future__ import annotations

import datetime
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
             opener: Opener = urllib.request.urlopen, timeout: float = 60.0
             ) -> tuple[dict, dict]:
    """GET ``BASE_URL + path`` and return (json payload, lower-cased response headers)."""
    if not token:
        raise GFWBlocked("GFW_TOKEN is not set in the process environment")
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
               opener: Opener = urllib.request.urlopen) -> tuple[dict, dict]:
    """One page of GET /v3/events."""
    return _request("/v3/events", events_params(datasets, start, end, limit, offset, vessels),
                    token, opener)


def dataset_versions(payload: dict, headers: dict | None = None) -> list[str]:
    """Resolved dataset versions (``:latest`` is only an alias) from metadata or x-datasets."""
    found: list[str] = []
    meta = payload.get("metadata") or {}
    for d in meta.get("datasets") or []:
        if isinstance(d, str) and d not in found:
            found.append(d)
    header = (headers or {}).get("x-datasets")
    if header:
        for d in str(header).split(","):
            d = d.strip()
            if d and d not in found:
                found.append(d)
    return found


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
              opener: Opener = urllib.request.urlopen) -> dict:
    """Follow ``nextOffset`` until it is null, failing closed on anything inconsistent.

    - every page must carry an ``entries`` list and an integer ``total`` that never changes;
    - pages must be contiguous: each ``nextOffset`` must equal ``offset`` + the entries on that
      page (no skipped range, no empty page that still points onward), and the running count
      may never exceed ``total`` -- so a capped walk is a true prefix, not a sample with holes;
    - when the walk ends on its own, the entries collected must equal ``total``;
    - ``complete`` is False only when ``max_pages`` stopped the walk (a capped run is never
      reported as the whole population);
    - duplicate event IDs are counted and reported, not hidden;
    - with ``expected_version``, the response must report exactly ``dataset`` (same dataset
      AND version) and nothing else; reporting none is an error (see ``check_resolved``).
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
        for v in dataset_versions(payload, headers):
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
    return {"dataset": dataset, "entries": entries, "total": total, "pages": pages,
            "complete": complete, "versions": versions,
            "duplicate_ids": len(ids) - len(set(ids))}


def search_vessel(token: str | None, query: str,
                  dataset: str = VESSEL_IDENTITY_DATASET, limit: int = 50,
                  since: str | None = None,
                  opener: Opener = urllib.request.urlopen) -> dict:
    """One page of GET /v3/vessels/search (``since`` = the next-page token GFW returned)."""
    return _search_page(token, query, dataset, limit, since, opener)[0]


def _search_page(token, query, dataset, limit, since, opener) -> tuple[dict, dict]:
    params: list[tuple[str, Any]] = [("query", query), ("datasets[0]", dataset), ("limit", limit)]
    if since:
        params.append(("since", since))
    return _request("/v3/vessels/search", params, token, opener)


def search_vessel_all(token: str | None, query: str,
                      dataset: str = VESSEL_IDENTITY_DATASET, limit: int = 50,
                      max_pages: int = 20, expected_version: str | None = None,
                      opener: Opener = urllib.request.urlopen) -> dict:
    """Every page of a vessel search, following the ``since`` token, failing closed.

    - every page must carry an ``entries`` list and the same integer ``total``;
    - the walk is complete only when GFW sends no further ``since`` token AND the entries
      collected equal ``total``; an empty page that still carries a token, or a final count
      that differs from ``total``, is an error (never a completed "no match" search);
    - a repeated token is an error; ``max_pages`` stopping the walk gives ``complete: False``;
    - with ``expected_version``, the response must report exactly ``dataset`` (see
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
        for v in dataset_versions(payload, headers):
            if v not in versions:
                versions.append(v)
        pages += 1
        nxt = payload.get("since")
        if nxt and not page:
            raise GFWError(f"vessel-search page for {query!r} was empty but carried a cursor "
                           f"({len(entries)} of {total} collected)")
        if not nxt:
            if len(entries) != total:
                raise GFWError(f"vessel search for {query!r} ended with {len(entries)} entries "
                               f"but total={total}")
            if expected_version is not None:
                check_resolved(dataset, versions, expected_version)
            return {"entries": entries, "total": total, "pages": pages, "complete": True,
                    "versions": versions, "deprecated": deprecated}
        if nxt in token_seen:
            raise GFWError(f"vessel-search pagination repeated its token for {query!r}")
        token_seen.add(nxt)
        since = nxt
    if expected_version is not None:
        check_resolved(dataset, versions, expected_version)
    return {"entries": entries, "total": total, "pages": pages, "complete": False,
            "versions": versions, "deprecated": deprecated}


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

    - ``dated_match``: a record with this ssvid whose parsed UTC dates cover part of the window;
    - ``ssvid_undated``: no dated match, and at least one record with this ssvid has a missing
      or unparseable date -- it might cover the window, so the outcome is unknown;
    - ``ssvid_outside_window``: every record with this ssvid is properly dated and none covers
      the window (e.g. a 2012-13 record for a 2024 sample);
    - ``no_ssvid_match``: no self-reported record carries this ssvid.
    """
    utc = datetime.timezone.utc
    lo = datetime.datetime.fromisoformat(start).replace(tzinfo=utc)
    hi = datetime.datetime.fromisoformat(end).replace(tzinfo=utc)
    seen_ssvid = undated = False
    for e in entries:
        for rec in (e.get("selfReportedInfo") or []):
            if str(rec.get("ssvid", "")) != str(mmsi):
                continue
            seen_ssvid = True
            a = _gfw_time(rec.get("transmissionDateFrom"))
            b = _gfw_time(rec.get("transmissionDateTo"))
            if a is None or b is None:
                undated = True
                continue
            if a < hi and b >= lo:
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


def starts_in_window(event: dict, start: str, end: str) -> bool:
    """True if the event starts on a UTC date in [start, end); ``end`` is exclusive."""
    s = str(event.get("start") or "")[:10]
    return bool(s) and start <= s < end


def spans_window(event: dict, start: str, end: str) -> bool:
    """True if the event began before ``start`` and had not ended by ``end``."""
    s = str(event.get("start") or "")[:10]
    e = str(event.get("end") or "")[:10]
    return bool(s) and s < start and (not e or e >= end)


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
def agreement(ours: list[dict], gfw: list[dict], **options) -> dict:
    """Fail closed until the identity-aware evaluation contract is implemented."""
    raise NotImplementedError(
        "GS-10: implement identity-first, interval-aware, one-to-one GFW matching; "
        "proximity alone cannot establish agreement. See PLAN.md section 7."
    )
