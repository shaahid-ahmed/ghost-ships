# GS-04 — Global Fishing Watch access and comparability probe

Owner: T3 (@vrathod07). Status: **completed** — the acceptance run (below) was made on
2026-12-08 03:34 UTC from the merged PR #30 client (commit `c8f88d3`, clean tree, recorded in
the summary itself): status `ok`, exact v5.0 dataset identity on every page for gaps,
encounters and vessel identity, every bounded paging check held, and 5 of 5 sampled NOAA MMSIs
had dated identity matches. The gap-comparability limitation and the open items below are
recorded as limits, not as negative findings. GFW events are the output of GFW's own
algorithms: **not ground truth**. Absence in GFW is not a negative label; disagreement is not
a false positive (AGENT_RULES §2). Matching itself is GS-10.

## How to run

```bash
export GFW_TOKEN=...                  # process environment only; never commit
python3 scripts/probe_gfw.py          # 2024-01-01..03, US EEZ 8456/8453, gaps+encounters+port visits
```

The US scope is **US EEZ 8456 + Hawaii 8453 only**. Alaska (8463) is left out on purpose,
because the NOAA MarineCadastre 2024 release we compare against excludes Alaska; US territories
are not included yet. Every summary records this as `us_eez_scope`.

Each run writes a new `data/gfw_probe/summary[_tiny]_<UTC stamp>.json` (an existing file is
never overwritten) with `client_commit` and `client_dirty` (local edits to the client code).
Raw entries go to `data/gfw_probe/<dataset>.entries_<UTC stamp>.json`, named in the summary
(`raw_cache`), also never overwritten. Top-level `status` is `ok` only when every requested
check fully ran:

- every requested dataset succeeded, and in a full run its walk completed rather than stopping
  at `--max-pages`;
- the GFW → NOAA membership check, when there are US-tagged events to check, had the NOAA file
  for every day of the window;
- the identity sample, when requested, found as many MMSIs as asked for, and every search ended
  without an error and without hitting the page cap.

Otherwise it is `partial` or `error`, with each reason in `errors`, and the exit code is 1
(`BLOCKED`, exit 2, when access is refused). Invalid arguments, an unreadable pinned version in
`configs/config.yaml`, or an existing `--summary` path are rejected before any request, with
no summary. Once the run starts, a summary is written however it ends. The summary records
where the pinned version came from (`dataset_version_source`). Only encounters falls back to its
second spelling, and only when GFW says the dataset is unknown (a 404, or a 400/422 whose
message says the dataset is unknown or not found). The message test is a text match: a plain
date or parameter error does not fall back, but a structured error that names the `datasets`
field and contains "invalid" can; the final status is then still `error`, and the first error
is kept in `fallback_attempts`. A
full dataset ID in `--datasets` must carry the pinned version, and flags must be spelled in
full (no abbreviations).

- Client: `src/ghost_ships/validation/gfw.py` (stdlib `urllib`, no new dependency).
  `GET https://gateway.api.globalfishingwatch.org/v3/events`, Bearer token, `datasets[i]`
  array syntax, `start-date` inclusive / `end-date` **exclusive**.
- **Versions are pinned and enforced.** Requests name `…:v5.0` explicitly (from
  `validation.gfw_dataset_version` in `configs/config.yaml`), never `:latest`, which GFW moved
  from v4 to v5 on 2026-10-21. Every page must report exactly the requested dataset and version;
a page reporting another, or none, is an error for that dataset (marked `error`; the run ends
`partial` or `error`).
  The vessel-identity search is pinned the same way (`public-global-vessel-identity:v5.0`, the
  current explicit version on GFW's key-concepts page). For every pinned request the response
  must report a dataset (metadata or `x-datasets`) and every reported identifier must equal
  the requested one exactly: same dataset and same version. A different dataset (for example
  port-visits metadata on a gaps request), a different version, no report at all, or a
  malformed report (a non-string entry) is an error for that dataset or that identity search,
  checked on every page; the run then ends `partial` or `error`. Any `x-deprecated-dataset`
  header is recorded.
- **Vessel search fails closed too.** Every page must carry an `entries` list and the same
  integer `total`; the search is complete only when GFW sends no further `since` cursor AND
  the entries collected equal `total`. An empty page that still carries a cursor, or a final
  count short of `total`, is an error, never a completed "no match".
- **Events without an MMSI are never dropped.** Every US-tagged, non-gear event stays in the
  count (`events`); one with no `vessel.ssvid` is counted as `primary_ssvid_missing`. For
  encounters, one whose partner `encounter.vessel.ssvid` is missing is counted as
  `partner_ssvid_missing` and its all-participants outcome as unknown.
- **Pagination fails closed.** Every page must carry an `entries` list and an integer `total`
  that does not change; pages must be contiguous (each `nextOffset` equals `offset` plus the
  entries on that page, so no range is skipped and no empty page points onward) and the
  running count may never exceed `total`, which makes a capped walk a true prefix; a walk
  that ends must have collected exactly `total` entries; duplicate IDs are reported
  separately; a walk stopped by the page cap is reported `complete: false`.
- **Identity dates are parsed, not compared as text.** `transmissionDateFrom/To` are parsed as
  UTC (GFW's `… UTC` form, or ISO 8601 with `Z` or an offset, converted to UTC). A record with a
  missing or unparseable date makes the outcome `ssvid_undated` (unknown), never "outside the
  day". Outcomes: dated match / ssvid only outside the day / ssvid undated / no ssvid after a
  full search / inconclusive (search capped).
- Output: aggregate counts only to a new timestamped `data/gfw_probe/summary[_tiny]_<UTC stamp>.json`; raw API entries cached in
  `data/gfw_probe/<dataset>.entries_<UTC stamp>.json`. Both are gitignored and must not be committed (terms and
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
Regions MRGIDs (8456 United States EEZ, 8453 United States EEZ (Hawaii), 8404 Bahamian EEZ, excluded;
Alaska 8463 excluded to match NOAA MarineCadastre coverage).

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

## Acceptance run with the merged client (2026-12-08 03:34 UTC)

```bash
python3 scripts/probe_gfw.py --tiny    # 2024-01-01 only; gaps + encounters; 2 events/page, ≤ 3 pages; 5 identity lookups
```

Committed evidence: [`docs/gfw_probe_acceptance_summary.json`](gfw_probe_acceptance_summary.json),
a byte-identical copy of the run's aggregate summary
`data/gfw_probe/summary_tiny_20261208T033416Z.json`, SHA-256
`166953b180a4713d903cbd5d47ea61611fca91580fefa9341fce388dc2071279`. It holds counts, dataset identifiers, check
names and file names only: no raw entries, MMSIs, event or vessel IDs, or token.
`tests/test_gfw_probe.py::TestAcceptanceEvidence` pins that hash and checks every figure in
this section against the file. The raw caches (`gaps.entries_20261208T033416Z.json`,
`encounters.entries_20261208T033416Z.json`) stay local and gitignored.
The summary records `client_commit` `c8f88d3` (the merge of PR #30 into main),
`client_dirty: false`, `dataset_version_pinned: v5.0` from `configs/config.yaml`, and
`errors: []`. Top-level status `ok`, exit 0.

| Check | Gaps | Encounters | Vessel identity |
|---|---|---|---|
| Dataset reported (checked on every page) | exactly `public-global-gaps-events:v5.0` | exactly `public-global-encounters-events:v5.0` | exactly `public-global-vessel-identity:v5.0`; no deprecation header |
| Events overlapping 2024-01-01 (`total`) / fetched | 8,711 / 6 (3 pages × 2) | 3,082 / 6 (3 pages × 2) | 5 searches, each complete |
| Unique / duplicate / missing IDs | 6 / 0 / 0 | 6 / 0 / 0 | 0 duplicate entries |
| Checks the client enforced (`checks_enforced`) | entries list, stable integer total, contiguous offsets, running count ≤ total, finished walk = total, exact identity every page | same | entries list, stable integer total, no empty page with a cursor, no repeated cursor, running count ≤ total, finished search = total, exact identity every page |
| Walk complete | no, by design (bounded sample) | no, by design | yes, all 5 |
| Sampled events tagged US EEZ (8456 / 8453) | 0 of 6 | 0 of 6 | — |
| NOAA → GFW dated identity (`ais-2024-01-01.csv.zst`, 5 of 5 requested MMSIs sampled) | — | — | **5 dated matches**; 0 outside the day, 0 undated, 0 no ssvid after full search, 0 inconclusive, 0 search errors |

The reading notes under the 17:38 run below apply unchanged: the walk was intentionally
incomplete; zero US-tagged events in six sampled is not a negative finding; no live
encounter-partner lookup has been made (no US-tagged encounter sampled; unit-tested only);
5 of 5 shows the MMSI ↔ `ssvid` mapping is usable, not a match rate; NOAA lacks GFW's
satellite-reception variables. This run is the first to exercise live the fourth- to
seventh-review changes (status rule, per-page identity, provenance, timestamped files).

## Superseded: tiny run with the third-pass client (2026-12-07 17:38 UTC)

```bash
python3 scripts/probe_gfw.py --tiny    # 2024-01-01 only; gaps + encounters; 2 events/page, ≤ 3 pages; 5 identity lookups
```

Client: commit `9a7f141` (second- and third-review checks: exact dataset identity, page
contiguity, running-count bound, `ssvid_undated`, UTC identity dates). That client did not yet
write `client_commit` into the summary; the attribution rests on timing (commit 17:37:56 UTC,
run 17:38:43 UTC, clean working tree), not on the artifact itself. Artifact:
`data/gfw_probe/summary_tiny.json` from that run (aggregate only, gitignored; that client still
overwrote one fixed path, so later runs write timestamped files instead). Status `ok`; no
request blocked. Earlier tiny runs at 15:37 UTC (before the second review) and 16:48 UTC
(commit `34a2f5d`, before the third pass) gave the same counts and are superseded by this one.

| Check | Gaps | Encounters | Vessel identity |
|---|---|---|---|
| Identifier requested | `public-global-gaps-events:v5.0` | `public-global-encounters-events:v5.0` | `public-global-vessel-identity:v5.0` |
| Dataset the response reported | exactly the requested identifier | exactly the requested identifier | exactly the requested identifier; no deprecation header |
| Events overlapping 2024-01-01 (`total`) | 8,711 | 3,082 | — |
| Pages read × page size | 3 × 2 | 3 × 2 | every result page followed |
| Fetched / unique / duplicate IDs | 6 / 6 / 0 | 6 / 6 / 0 | — |
| Checks held on every page | `entries` list, stable integer `total`, contiguous offsets (`nextOffset` = `offset` + entries), running count ≤ `total` | same | `since` token followed to the end, no repeated cursor |
| Walk complete | **no, by design** (bounded sample) | **no, by design** | yes for all 5 searches: no cursor left and entries = `total` in each |
| Sampled events tagged US EEZ (8456 / 8453) | 0 of 6 | 0 of 6 (0 with a missing partner `ssvid`) | — |

**Identity mapping (NOAA → GFW).** 5 MMSIs sampled from `ais-2024-01-01.csv.zst`: **5 dated
matches** (a `selfReportedInfo` record with that `ssvid` transmitting on 2024-01-01), 0 with
the ssvid only outside the day or undated, 0 with no ssvid after a full search, 0 inconclusive.

**How to read it.**

- **Pagination was intentionally incomplete.** `--tiny` reads at most 3 pages of 2, so 6 of
  8,711 gap events and 6 of 3,082 encounters. That demonstrates authenticated paging, a stable
  `total` and contiguous offsets with the pinned identifiers; it is not a full walk. The
  "fetched must equal total" check runs only when a walk ends on its own: it is covered by unit
  tests, and the full walk of 2026-11-28 (old client) did end with fetched = total for gaps and
  encounters.
- **Zero US-EEZ-tagged events in six sampled events is not a negative finding.** The sample is
  the first pages of a global, unfiltered result, so it says nothing about how many GFW events
  carry US EEZ labels. For the same reason no event was eligible for the GFW → NOAA membership
  check (0 MMSIs), and the encounter-partner check was not exercised live: no live
  encounter-partner lookup has been made yet; the logic is unit-tested only.
- **The third-pass checks held live:** page contiguity, the running-count bound, and UTC
  identity dates with the separate `ssvid_undated` outcome (0 undated in the sample).
- **Changed after this run (fourth, independent review), unit-tested only, not yet run live:**
  `partial`/`error` status with exit 1 and per-dataset errors (previously a failed dataset could
  still give `ok`); encounters-only fallback on an unknown-dataset answer; rejection of a
  `--datasets` version other than the pin; `--tiny` refusing any explicitly passed option it
  overrides; network errors and timeouts reported as errors; `client_commit`/`client_dirty` and
  timestamped summaries; `pagination_checks.checks_enforced` listing the checks the client
  actually ran; missing event IDs and duplicate vessel-search entries counted; identity records
  with an inverted date range treated as undated and a record ending exactly at the day's start
  not counted as a match; event window buckets (`starts_inside`, `spans_window`,
  `ended_inside`, `time_unparseable`, `time_inverted`) computed in UTC. A later pass made `ok`
also require a complete GFW → NOAA membership check, uncapped identity searches and a full
identity sample, and checks dataset identity on every page. End-to-end tests drive `main()` against a
  fake API (success, all-404, one dataset failing, encounters fallback, timeout).
- **The second-review checks held against the live API**: each response named exactly the
  requested dataset and version, the identity searches reported their version, and every
  identity search ended with entries equal to `total`. Missing-partner accounting was not
  exercised live (no US-tagged encounter in the sample).
- **Identity linking works for broadcasting vessels** with the pinned dataset, in a sample of
  five. That is evidence the MMSI ↔ `ssvid` mapping can be used, not a match rate.
- **The gap-comparability limitation is unchanged:** NOAA has none of GFW's satellite-reception
  variables (`positionsPerDaySatReception`, `positions12HoursBeforeSat`), so matching GFW
  AIS-off events does not reproduce their classification rule (see Comparability below).

## Optional: full re-run with the fixed client

Not needed for the acceptance above; useful before GS-10 to replace the 2026-11-28 figures
that came from the old client.

| Field | Value |
|---|---|
| Pinned v5.0 identifiers accepted, exact dataset identity verified on every page | verified in the 2026-12-08 03:34 UTC acceptance run (above) |
| Full walk ends with fetched = total (gaps, encounters) | not run with the fixed client |
| US-EEZ-tagged encounters: primary / partner / all-participants present in local NOAA files | not run with the fixed client |
| NOAA → GFW on a larger sample: dated / outside day / none after full search / inconclusive | not run beyond the 5-MMSI tiny sample |
| Duplicate IDs per dataset over a full walk | not run with the fixed client |

## Comparability with our detectors

| Our question | Closest GFW product | Comparable? |
|---|---|---|
| Q1 coverage-qualified gaps (T1) | `public-global-gaps-events` ("AIS off", `gap.intentionalDisabling`) | **Partially.** GFW gaps in this window are long (median ~54 days among GFW-tagged US events in the 2026-11-28 old-client run) and rely on satellite reception (`positionsPerDaySatReception`, `positions12HoursBeforeSat`); ours start at 60 min near shore from terrestrial NOAA data, which lacks those variables |
| Q2 close pairs (T2) | `public-global-encounters-events` | **Partially.** Fishing-related pairs only (fishing–carrier, –support, –bunker, fishing–fishing, tanker–fishing, carrier–bunker, support–bunker); both participants must be compared |
| Q3 identity / position (T3) | none | **No GFW counterpart** for implied-speed jumps or same-time conflicts |

Consequences for GS-10: report GFW availability per question; an empty comparable overlap is
`not_applicable`, never 0 % agreement; gear (`vessel.type == "gear"`) is excluded from vessel
comparisons; interval overlap, not start time, is the comparison unit; identity links require
a dated `selfReportedInfo` match; port visits need a region-filtered complete walk before use.

## Terms and attribution

GFW requires agreeing to its terms of use and attributing Global Fishing Watch in anything
published. Raw responses are not redistributed in this repository.
