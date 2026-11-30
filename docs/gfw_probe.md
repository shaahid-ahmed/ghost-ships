# GS-04 — Global Fishing Watch access and comparability probe

Owner: T3 (@vrathod07). Status: **completed** — authenticated access, resolved dataset
versions, complete pagination and MMSI identity mapping measured on 2026-11-28; the
comparability gaps are recorded below. GFW events are the output of GFW's own algorithms:
**not ground truth**. Absence in GFW is not a negative label; disagreement is not a false
positive (AGENT_RULES §2). Matching itself is GS-10.

## How to run

```bash
export GFW_TOKEN=...                  # process environment only; never commit
python3 scripts/probe_gfw.py          # 2024-01-01..03, US EEZ 8456/8453, gaps+encounters+port visits
```

- Client: `src/ghost_ships/validation/gfw.py` (stdlib `urllib`, no new dependency).
  `GET https://gateway.api.globalfishingwatch.org/v3/events`, Bearer token, `datasets[i]`
  array syntax, `start-date` inclusive / `end-date` **exclusive**, `limit`/`offset` paging
  following `nextOffset` until null.
- Output: aggregate counts only to `data/gfw_probe/summary.json`; raw API entries cached in
  `data/gfw_probe/*.entries.json`. Both are gitignored and must not be committed (terms and
  AGENT_RULES §5). Exit 2 = BLOCKED (no token / 401 / 403), never "zero events".
- Requires the NOAA pilot file(s) in `data/raw/` and the `zstd` CLI for the MMSI checks.

## Results — probe run 2026-11-28 20:42 UTC (window 2024-01-01 .. 2024-01-03)

NOAA file available for the MMSI checks: `ais-2024-01-01.csv.zst` only (Jan 2–3 not downloaded).

| Check | Gaps (AIS off) | Encounters | Port visits |
|---|---|---|---|
| Resolved version (`:latest` →) | `public-global-gaps-events:v5.0` | `public-global-encounters-events:v5.0` | `public-global-port-visits-events:v5.0` |
| Events overlapping the window (global `total`) | 11,611 | 9,394 | 1,078,333 |
| Fetched / unique IDs / pages | 11,611 / 11,611 / 117 | 9,394 / 9,394 / 94 | 20,000 / 20,000 / 200 |
| Pagination complete | **yes** | **yes** | **no** — stopped at the 200-page cap (1.9 % of total) |
| In US EEZ (8456 mainland / 8453 Hawaii) | 42 (10 / 32) | 2 (2 / 0) | 1,077 (1,066 / 11) — partial |
| Of which gear (not vessels) | 25 | 0 | 8 — partial |
| Vessels starting inside the window | 4 | 2 | 0 — partial |
| Vessels spanning the whole window | 11 | 0 | 1,064 — partial |
| Distance from shore at start | 95 – 1,485 km | 25 km | 0 – 250 km — partial |
| Median gap duration | 1,287 h (~54 days) | — | — |
| GFW vessel MMSIs present in NOAA 2024-01-01 | 5 of 17 | 2 of 2 | 111 of 1,046 — partial |

**Identity mapping (NOAA → GFW).** 20 MMSIs sampled from `ais-2024-01-01.csv.zst`, looked up
with `/v3/vessels/search` in `public-global-vessel-identity:latest`: **19 of 20** returned a
record whose `ssvid` equals the MMSI. GFW `ssvid` is the broadcast MMSI, so identity linking
works; one sampled MMSI is unknown to GFW.

**EEZ IDs confirmed.** GFW's `regions.eez` values are Marine Regions MRGIDs: 8456 = United
States EEZ, 8453 = United States EEZ (Hawaii), 8404 = Bahamian EEZ (excluded). US territories
(e.g. Puerto Rico, in the NOAA footprint) are not yet included in the filter.

**Client requirements found.** The API sits behind Cloudflare: the default client signature
is refused (HTTP 403, error 1010), so a custom `User-Agent` is required. The API host is
`gateway.api.globalfishingwatch.org` (the public site returns 404 for API paths).

**Correction to the 2026-11-23 interim numbers.** The interim client stopped after 50 pages
(5,000 of 11,611 gap events), so its "29 US gap events" was incomplete. The complete walk
above gives 42. Reports must use the complete figures.

## Interpretation

- **Gaps.** Of 17 US-EEZ vessel gaps, 11 were open across the whole window and started
  95–1,485 km offshore; those vessels were silent, so their absence from NOAA is expected.
  The 5 that do appear in NOAA are the vessels broadcasting near a gap edge inside the window.
- **Encounters.** Only 2 GFW encounters in US waters (both fishing vessels, 25 km from
  shore), and both vessels are in NOAA. GFW encounters cover fishing-related pairs only.
- **Port visits.** The global query is too large for this probe (1.08 M events, mostly
  long-running visits that began before the window). A complete US walk needs a
  server-side region filter; until then port-visit figures are partial and are not used
  for evaluation.

## Comparability with our detectors

| Our question | Closest GFW product | Comparable? |
|---|---|---|
| Q1 coverage-qualified gaps (T1) | `public-global-gaps-events` ("AIS off", `gap.intentionalDisabling`) | **Partially.** GFW gaps are long (median ~54 days here) and offshore and rely on satellite reception (`positionsPerDaySatReception`, `positions12HoursBeforeSat`); ours start at 60 min near shore from terrestrial NOAA data. NOAA supplies none of GFW's satellite-quality variables, so matching selected GFW events does not reproduce their rule. Only 4 US vessel gaps started in this 3-day window |
| Q2 close pairs (T2) | `public-global-encounters-events` | **Partially.** Fishing-related pairs only (fishing–carrier, –support, –bunker, fishing–fishing, tanker–fishing, carrier–bunker, support–bunker); 2 in US waters in this window; our close pairs cover all vessel types |
| Q3 identity / position (T3) | none | **No GFW counterpart** for implied-speed jumps or same-time conflicts |

Consequences for GS-10: report GFW availability per question; an empty comparable overlap is
`not_applicable`, never 0 % agreement; gear (`vessel.type == "gear"`) is excluded from vessel
comparisons; interval overlap, not start time, is the comparison unit; port visits need a
region-filtered complete walk before use.

## Terms and attribution

GFW requires agreeing to its terms of use and attributing Global Fishing Watch in anything
published. Raw responses are not redistributed in this repository.
