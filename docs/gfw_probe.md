# GS-04 — Global Fishing Watch access and comparability probe

Owner: T3 (@vrathod07). Status: **in progress** — access, versions and pagination are
measured; the identity and encounter checks were corrected after review (PR #30) and must be
re-run with the fixed client before GS-04 can close. GFW events are the output of GFW's own
algorithms: **not ground truth**. Absence in GFW is not a negative label; disagreement is not
a false positive (AGENT_RULES §2). Matching itself is GS-10.

## How to run

```bash
export GFW_TOKEN=...                  # process environment only; never commit
python3 scripts/probe_gfw.py          # 2024-01-01..03, US EEZ 8456/8453, gaps+encounters+port visits
```

- Client: `src/ghost_ships/validation/gfw.py` (stdlib `urllib`, no new dependency).
  `GET https://gateway.api.globalfishingwatch.org/v3/events`, Bearer token, `datasets[i]`
  array syntax, `start-date` inclusive / `end-date` **exclusive**.
- **Versions are pinned and enforced.** Requests name `…:v5.0` explicitly (from
  `validation.gfw_dataset_version` in `configs/config.yaml`), never `:latest`, which GFW moved
  from v4 to v5 on 2026-10-21. A response reporting another version, or none, stops the probe.
  The vessel-identity search is pinned the same way (`public-global-vessel-identity:v5.0`, the
  current explicit version on GFW's key-concepts page); a reported version that differs stops the
  probe, and any `x-deprecated-dataset` header is recorded.
- **Pagination fails closed.** Every page must carry an `entries` list and an integer `total`
  that does not change; a walk that ends must have collected exactly `total` entries; duplicate
  IDs are reported separately; a walk stopped by the page cap is reported `complete: false`.
- Output: aggregate counts only to `data/gfw_probe/summary.json`; raw API entries cached in
  `data/gfw_probe/*.entries.json`. Both are gitignored and must not be committed (terms and
  AGENT_RULES §5). Exit 2 = BLOCKED (no token / 401 / 403), never "zero events".
- Requires the NOAA pilot file(s) in `data/raw/` and the `zstd` CLI for the MMSI checks.

## What the 2026-11-28 run established (window 2024-01-01 .. 2024-01-03)

These results come from the client before the review fixes. Where they still stand:

| Check | Gaps (AIS off) | Encounters | Port visits |
|---|---|---|---|
| `:latest` resolved to (response metadata) | v5.0 | v5.0 | v5.0 |
| Global `total` overlapping the window | 11,611 | 9,394 | 1,078,333 |
| Fetched / unique IDs / pages | 11,611 / 11,611 / 117 | 9,394 / 9,394 / 94 | 20,000 / 20,000 / 200 |
| Walk complete | yes (fetched = total) | yes (fetched = total) | **no** — 200-page cap, 1.9 % of total |
| Events tagged US EEZ by GFW (8456 mainland / 8453 Hawaii) | 42 (10 / 32) | 2 (2 / 0) | partial |
| Of which gear (not vessels) | 25 | 0 | partial |

**GFW-tagged, not verified US-water tracks.** GFW assigns an event's EEZ from the event's
mean point; the track need not intersect that EEZ
([GFW data caveats](https://api-doc.globalfishingwatch.org/our-apis/documentation/docs/v3/general-api-doc/data-caveats)).
The counts above are "events GFW labels with a US EEZ ID", nothing more. EEZ IDs are Marine
Regions MRGIDs (8456 United States EEZ, 8453 United States EEZ (Hawaii), 8404 Bahamian EEZ, excluded).

**Client requirements found.** The API sits behind Cloudflare: the default client signature is
refused (HTTP 403, error 1010), so a custom `User-Agent` is required. The API host is
`gateway.api.globalfishingwatch.org`.

## Claims withdrawn or narrowed after review

| Earlier claim | Problem | Status |
|---|---|---|
| Encounters: "both vessels in NOAA", 2 of 2 | Only `vessel.ssvid` was checked; the partner (`encounter.vessel.ssvid`) was never looked up | **Withdrawn.** The fixed probe checks both participants and reports primary, partner and all-participants counts separately |
| NOAA → GFW identity: 19 of 20 found | A recursive search of the first result page; any `ssvid` field matched, including registry or 2012–13-only records, with no transmission dates checked and no further pages | **Withdrawn.** The fixed probe follows every page (`since` token) and counts only `selfReportedInfo` records whose `transmissionDateFrom/To` cover the sampled day. A non-match is "no ssvid match after full search" only when every page was read; a search stopped by the page cap without a dated match is "inconclusive", and nothing is called "unknown to GFW" |
| Gaps: 5 of 17 vessels "in NOAA", absent ones "silent as expected" | Membership was checked in the 2024-01-01 NOAA file only (Jan 2–3 not downloaded), anywhere in that day, not at the gap boundaries | **Narrowed** to a bounded Jan-1 membership check; no conclusion about why other vessels are absent or about gap edges |
| `gfw_dataset_version: v5.0` "frozen" | Requests still asked for `:latest` | **Fixed**: event and vessel-identity identifiers pinned to `:v5.0` and checked against the versions the response reports |
| Pagination "complete" | A walk ending early with fewer entries than `total` would still have been marked complete | **Fixed** with count and shape checks (no such case occurred in the recorded run: fetched = total for gaps and encounters) |

## To close GS-04: a tiny authenticated run with the fixed client

The 2026-11-28 run walked thousands of events with the old client, so it is not the "tiny
authenticated 2024 query" the acceptance asks for, and it predates the pin and pagination
fixes. Closing evidence is a small run with the pinned client:

```bash
export GFW_TOKEN=...
python3 scripts/probe_gfw.py --tiny    # 2024-01-01 only; gaps + encounters; 2 events/page, ≤ 3 pages; 5 identity lookups
```

It writes `data/gfw_probe/summary_tiny.json` (aggregate only). Record below: the resolved
versions, the pagination checks that held, and the identity outcomes — or the exact blocker
(HTTP status and message) if access or the pinned identifiers are refused. A blocker is
recorded as BLOCKED, never as zero.

| Field (tiny run) | Value |
|---|---|
| HTTP access with the pinned identifiers | not yet run |
| Versions reported for gaps / encounters / vessel identity | not yet run |
| Pagination checks held (pages read, offsets advanced, stable total) | not yet run |
| Identity outcomes for 5 NOAA MMSIs (dated / outside day / none after full search / inconclusive) | not yet run |

## Optional: full re-run with the fixed client

| Field | Value |
|---|---|
| Pinned v5.0 identifiers accepted, versions verified | not yet re-run |
| Encounters: primary / partner / all-participants present in local NOAA files | not yet re-run |
| NOAA → GFW: dated matches, ssvid only outside the day, no ssvid after full search, inconclusive (search capped) | not yet re-run |
| Duplicate IDs per dataset | not yet re-run |

## Comparability with our detectors

| Our question | Closest GFW product | Comparable? |
|---|---|---|
| Q1 coverage-qualified gaps (T1) | `public-global-gaps-events` ("AIS off", `gap.intentionalDisabling`) | **Partially.** GFW gaps in this window are long (median ~54 days among GFW-tagged US events) and rely on satellite reception (`positionsPerDaySatReception`, `positions12HoursBeforeSat`); ours start at 60 min near shore from terrestrial NOAA data, which lacks those variables |
| Q2 close pairs (T2) | `public-global-encounters-events` | **Partially.** Fishing-related pairs only (fishing–carrier, –support, –bunker, fishing–fishing, tanker–fishing, carrier–bunker, support–bunker); both participants must be compared |
| Q3 identity / position (T3) | none | **No GFW counterpart** for implied-speed jumps or same-time conflicts |

Consequences for GS-10: report GFW availability per question; an empty comparable overlap is
`not_applicable`, never 0 % agreement; gear (`vessel.type == "gear"`) is excluded from vessel
comparisons; interval overlap, not start time, is the comparison unit; identity links require
a dated `selfReportedInfo` match; port visits need a region-filtered complete walk before use.

## Terms and attribution

GFW requires agreeing to its terms of use and attributing Global Fishing Watch in anything
published. Raw responses are not redistributed in this repository.
