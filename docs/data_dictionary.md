# Source and field contract

## Verified metadata vs unverified row schema

The official 2024 metadata describes one-minute sampling, exclusion of Alaska,
and updates of IMO, CallSign, VesselName, Length, Width and VesselType using AVID.
Treat those attributes as provider-processed, not untouched broadcast identity.[1]

The checked source listing has 366 daily `.csv.zst` objects. The snapshot contains
filenames only; no full source file was downloaded during this review.[2]

The following is a **candidate mapping** pending a real row/header probe in GS-02.
Record exact dtype, null/sentinel frequency, units and provenance before M1.

| Source field | Normalized meaning | Evidence-preserving treatment |
|---|---|---|
| MMSI | string identifier | Validate syntax without coercive repair; invalid -> quarantine |
| BaseDateTime | UTC event time | Preserve raw value; parse failures explicit; never use wall clock for replay latency |
| LAT / LON | WGS84 position | Validate finite ranges; preserve suspect points for identity evidence; do not drop inland/coastal points from a coarse land mask |
| SOG / COG / Heading | speed/course/heading | Establish units/sentinels from source docs and pilot; unknown speed is not zero |
| VesselName / CallSign / IMO | provider-processed identity | Retain source strings and provider provenance; missing != new identity |
| VesselType / Status / Cargo | vessel attributes | Profile availability/accuracy; type is context, not proof |
| Length / Width / Draft | reported/provider dimensions | Profile missingness; no draught detector in required scope |
| TransceiverClass | expected class indicator | Verify presence; class-specific cadence only where available |

Add `source_file`, `source_sha256`, `source_row_key`, `schema_version`, `ingested_at`,
`date`, `qc_flags`, and duplicate multiplicity. Never key deduplication on MMSI/time
alone. Preserve identical-duplicate counts and contradictory same-time observations.
Maintain a `heard_at` timeline using every usable MMSI/time receipt, even when the
position is invalid; otherwise cleaning can invent gaps. Gold event schema, provisional
alert IDs vs canonical final IDs, run manifests and censoring are specified in PLAN section 4.

## Reference layers: acquisition gates, not already available assets

| Layer | Intended use | GS-03 acceptance evidence |
|---|---|---|
| NGA World Port Index | distance to listed ports | Real download/version/license; missing/small ports and anchorages acknowledged |
| Marine Regions EEZ | geographic context | Version/attribution/CRS; boundary validity; not a proxy for radio coverage |
| Natural Earth | display/coastline context | Version/resolution; no authoritative inland-water rejection |
| Optional anchorage layer | improve port confound | Terms, spatial coverage and independent inspection before adoption |
| GFW Events API | external algorithm agreement | GS-04: token, versions, pagination, comparable event/identity population; not ground truth |

Do not repeat the proposal's blanket CC0/free/no-account claims without checking each
actual product. Until terms are recorded, keep reference data and API caches out of git.
No measured full-year storage number exists; use the M0 capacity worksheet, not a
compressed-file upper bound or a 365-day estimate.

## Sources

[1] https://www.fisheries.noaa.gov/inport/item/73064
[2] https://noaaocm.blob.core.windows.net/ais/csv2/csv2024/index.html
