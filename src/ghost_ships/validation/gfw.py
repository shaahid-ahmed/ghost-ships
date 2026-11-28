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

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable, Iterable

BASE_URL = "https://gateway.api.globalfishingwatch.org"
# Cloudflare in front of the API rejects generic client signatures (error 1010,
# observed 2026-11-23 with the default urllib/curl User-Agent), so always send our own.
USER_AGENT = "ghost-ships-gs04-probe/0.2 (NYU CS-GY 6513 course project)"

GAPS_DATASET = "public-global-gaps-events:latest"
# GFW documentation spells the encounters dataset both ways; the probe records which works.
ENCOUNTER_DATASETS = ("public-global-encounters-events:latest",
                      "public-global-encounter-events:latest")
PORT_VISITS_DATASET = "public-global-port-visits-events:latest"
VESSEL_IDENTITY_DATASET = "public-global-vessel-identity:latest"

Opener = Callable[..., Any]


class GFWError(RuntimeError):
    """The request failed for a reason other than refused access (bad request, 5xx, network)."""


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
        raise GFWError(f"HTTP {e.code}: {detail}") from e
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


def fetch_all(token: str | None, dataset: str, start: str, end: str,
              page_size: int = 100, max_pages: int = 50,
              opener: Opener = urllib.request.urlopen) -> dict:
    """Follow ``nextOffset`` until it is null. ``complete`` is False if ``max_pages`` stopped
    the walk early, so a capped run can never be reported as the whole population."""
    entries: list[dict] = []
    versions: list[str] = []
    offset, pages, total = 0, 0, None
    while offset is not None and pages < max_pages:
        payload, headers = get_events(token, [dataset], start, end, page_size, offset,
                                      opener=opener)
        entries.extend(payload.get("entries") or [])
        total = payload.get("total", total)
        for v in dataset_versions(payload, headers):
            if v not in versions:
                versions.append(v)
        nxt = payload.get("nextOffset")
        if nxt is not None and nxt <= offset:
            raise GFWError(f"pagination did not advance (offset={offset}, nextOffset={nxt})")
        offset = nxt
        pages += 1
    return {"dataset": dataset, "entries": entries, "total": total, "pages": pages,
            "complete": offset is None, "versions": versions}


def search_vessel(token: str | None, query: str,
                  dataset: str = VESSEL_IDENTITY_DATASET,
                  opener: Opener = urllib.request.urlopen) -> dict:
    """GET /v3/vessels/search for an MMSI (or name/IMO) in the vessel-identity dataset."""
    payload, _ = _request("/v3/vessels/search", [("query", query), ("datasets[0]", dataset)],
                          token, opener)
    return payload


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


def payload_has_ssvid(payload: Any, mmsi: str) -> bool:
    """Does any ``ssvid`` field anywhere in a GFW response equal this MMSI?"""
    if isinstance(payload, dict):
        if str(payload.get("ssvid", "")) == str(mmsi):
            return True
        return any(payload_has_ssvid(v, mmsi) for v in payload.values())
    if isinstance(payload, list):
        return any(payload_has_ssvid(v, mmsi) for v in payload)
    return False


# ----------------------------------------------------------------------- GS-10
def agreement(ours: list[dict], gfw: list[dict], **options) -> dict:
    """Fail closed until the identity-aware evaluation contract is implemented."""
    raise NotImplementedError(
        "GS-10: implement identity-first, interval-aware, one-to-one GFW matching; "
        "proximity alone cannot establish agreement. See PLAN.md section 7."
    )
