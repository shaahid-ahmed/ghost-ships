# GS-04 — Global Fishing Watch access and comparability probe

Owner: T3 (@vrathod07). Status: **in progress** — access works; the full probe run
(`scripts/probe_gfw.py`) must still be executed and its aggregate summary recorded below.
GFW events are the output of GFW's own algorithms: **not ground truth**. Absence in GFW is
not a negative label; disagreement is not a false positive (AGENT_RULES §2).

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
- Requires the NOAA pilot file(s) in `data/raw/` (`scripts/ingest.py --fetch 2024-01-01`)
  and the `zstd` CLI for the MMSI checks.

## Observed so far (manual runs, 2026-11-23)

Measured from the cached response `data/gfw_probe/us_gap_events.json` written by the
interim client on 2026-11-23 (gaps dataset, window 2024-01-01..2024-01-03, US-EEZ filter):

| Check | Result |
|---|---|
| Authenticated access | **Works** with a personal token |
| Client requirement | A custom `User-Agent` is required: the default client signature was refused by Cloudflare (HTTP 403, error 1010). Wrong host (`globalfishingwatch.org/api/...`) returns 404; the API host is `gateway.api.globalfishingwatch.org` |
| US gap events (EEZ 8456 or 8453) | **29** — 22 labelled `8453` (around Hawaii), 7 labelled `8456` (US mainland coasts) |
| Vessel type | 21 `gear` (buoys/nets, not vessels); 8 vessels: 3 fishing, 2 passenger, 2 other_non_fishing, 1 insufficient_data |
| Timing vs window | All 29 started before 2024-01-01 and had not ended by 2024-01-04 (they *span* the window; none starts in it) |
| Distance from shore at gap start | 95 – 1,485 km |
| GFW → NOAA MMSI presence | 0 of the 29 MMSIs present in `ais-2024-01-01.csv.zst` (verified by direct scan) |
| Region-filter note | An earlier lat/lon bounding-box filter returned 42 events; the 13 removed by the EEZ-label filter were 3 labelled `8404` (positions in Bahamian waters) and 10 with no EEZ label (high seas) |

**Interpretation.** 0/29 is expected, not a mapping failure: an AIS-off event means the vessel
was not broadcasting, so it cannot appear in NOAA reports during the gap. Identity mapping
must be tested on vessels known to be broadcasting (NOAA → GFW vessel search, and port
visits), which the probe script now does.

**EEZ IDs.** `8456` and `8453` are inferred from event positions, not yet confirmed against
GFW's region list. US territories (e.g. Puerto Rico) are not yet included.

## Still to record from `scripts/probe_gfw.py` (not yet run)

| Field | Value |
|---|---|
| Resolved dataset versions (`metadata.datasets`) | not yet recorded |
| `total` / fetched / unique IDs / pages / pagination complete | not yet recorded |
| Encounters dataset spelling that works | not yet recorded |
| US-EEZ encounters and port visits (vessels / gear) | not yet recorded |
| NOAA → GFW vessel search: sampled MMSIs found by `ssvid` | not yet recorded |

## Comparability with our detectors (from GFW documentation and the fields above)

| Our question | Closest GFW product | Comparable? |
|---|---|---|
| Q1 coverage-qualified gaps (T1) | `public-global-gaps-events` ("AIS off", `gap.intentionalDisabling`) | **Partially.** GFW gaps are long and offshore and rely on satellite reception (`positionsPerDaySatReception`, `positions12HoursBeforeSat`); ours start at 60 min near shore from terrestrial NOAA data. NOAA supplies none of GFW's satellite-quality variables, so matching selected GFW events does not reproduce their rule. Expect a small or empty comparable subset |
| Q2 close pairs (T2) | `public-global-encounters-events` | **Partially.** GFW encounters cover fishing-related pairs only (fishing–carrier, –support, –bunker, fishing–fishing, tanker–fishing, carrier–bunker, support–bunker); our close pairs cover all vessel types |
| Q3 identity / position (T3) | none | **No GFW counterpart** for implied-speed jumps or same-time conflicts |

Consequences for GS-10: report GFW availability per question; an empty comparable overlap is
`not_applicable`, never 0 % agreement; gear (`vessel.type == "gear"`) is excluded from vessel
comparisons; interval overlap, not start time, is the comparison unit.

## Terms and attribution

GFW requires agreeing to its terms of use and attributing Global Fishing Watch in anything
published. Raw responses are not redistributed in this repository.
