# Source and field contract

## Verified: the real 2024 row schema (GS-02 probe, 2026-11-18)

The official 2024 metadata describes one-minute sampling, exclusion of Alaska, and updates of
IMO, CallSign, VesselName, Length, Width and VesselType using AVID. Treat those attributes as
provider-processed, not untouched broadcast identity.[1] The listing holds 366 daily
`.csv.zst` objects.[2]

Three contiguous pilot days (2024-01-01..03) were downloaded and checksummed via
`scripts/ingest.py`; `ais-2024-01-02` was fully decoded. Measurements:
`docs/pilot_profile.json`, `docs/source_manifest.json`, `docs/capacity_worksheet.md`.

**The header is snake_case with longitude before latitude** — not the TitleCase mapping the
proposal assumed. Exact order, 17 columns, CRLF line endings:

```
mmsi,base_date_time,longitude,latitude,sog,cog,heading,vessel_name,imo,call_sign,
vessel_type,status,length,width,draft,cargo,transceiver
```

`base_date_time` is `YYYY-MM-DD HH:MM:SS` with **no zone marker** (UTC per source metadata —
never infer a local zone). `imo` carries an `IMO` prefix when present.

| Column | Measured on the pilot day | Evidence-preserving treatment |
|---|---|---|
| `mmsi` | all 9 digits in the 2M-row sample; 12,274 distinct vessels | keep as string; validate syntax without repair; quarantine malformed values with the raw text |
| `base_date_time` | observed format `YYYY-MM-DD HH:MM:SS`; exhaustive parse validation remains outstanding | preserve the raw string; parse failures are explicit; never diff against replay wall-clock |
| `longitude`, `latitude` | lat 0.117 .. 85.04, lon -174.26 .. -62.85; only **11 rows above 60 N** in the whole day; no 0,0 | range-check and flag; keep suspect points as identity evidence rather than deleting them |
| `sog` | 0.23% empty, **4,534 failed numeric parses (including blanks)** in 2M rows, max reported **82.0 kn** | classify the non-numeric values before any speed filter; unknown speed is not 0; a *reported* 77 kn on a class-B pleasure craft is not an implied-speed outlier |
| `cog` | 16.8% empty | optional feature only |
| `heading` | **51.5% empty** | cannot be a required input for any detector |
| `vessel_name` | 0.08% empty | provider-corrected (AVID): churn is not raw broadcast churn |
| `imo` | **57.8% empty**; 42.2% carry the `IMO` prefix | identity context, never a join key on its own |
| `call_sign` | 10.6% empty | same |
| `vessel_type` | 0.5% empty; top codes 31, 37, 52, 30, 70, 36, 60, 80 | self-reported/provider-filled; context, not proof |
| `status` | **32.1% empty**; top codes 0, 12, 5, 1, 3 | never a filter on its own |
| `length` / `width` | 1.9% / 3.1% empty | provider-corrected dimensions |
| `draft` | **40.6% empty** | confirms the draught detector stays out of scope |
| `cargo` | 29.1% empty | context only |
| `transceiver` | `A` 73.9% / `B` 26.1% | class-specific cadence expectations (class B reports sparsely) |

Per-vessel cadence in the first 2M rows: median **124** reports, p95 **359**. These rates come
from a time-of-day-biased slice of one winter day — not annual statistics.

Add `source_file`, `source_sha256`, `source_row_key`, `schema_version`, `ingested_at`, `date`,
`qc_flags`, and duplicate multiplicity. Never key deduplication on MMSI/time alone. Preserve
identical-duplicate counts and contradictory same-time observations. Maintain a `heard_at`
timeline using every usable MMSI/time receipt, even when the position is invalid; otherwise
cleaning can invent gaps. The PO-approved planned `silver/positions` field/type handoff
for GS-07 is in [silver_positions_contract.md](silver_positions_contract.md): valid-position
rows only, separate `heard_at` receipts, T2-derived H3, and explicit conflict/multiplicity.
The proposed T1 [heard-at contract](silver_heard_at_contract.md) pins receipt
provenance, nullable positioned coordinates and same-time conflict behavior;
`project_evidence` is the bounded in-memory reference projection. Merged #49
adds a persisted local silver writer and a one-day Spark/YARN `heard_at` /
`positions` read-back (7,292,731 rows each on 2024-01-02); this is not an
atomic selected HDFS snapshot. The source-bound typed Parquet audit matched
all 7,292,731 physical Jan-2 rows; that day had no real quarantine rows.
Gold event schema, provisional alert IDs vs canonical final IDs, run
manifests and censoring are specified in PLAN section 4.

## Volume (measured, see `docs/capacity_worksheet.md`)

83.69 GiB compressed across 366 files; 3.78x decompression ratio; 7,292,731 rows in one day;
~316 GiB uncompressed CSV and ~3.3 billion rows projected for the year (single-day extrapolation, not a seasonal capacity estimate). Local typed bronze/quarantine is
**669,366,909 B** for Jan-2 (zero real quarantine); one YARN day of both silver
branches totals **1,175,409,239 B**. These are not representative seasonal
sizes or full-year approval; the stress calculation and quota are in the
[capacity worksheet](capacity_worksheet.md).

## 2024-export sentinel/code authority — unresolved (GS-05)

The observed `csv2/csv2024` 17-column snake-case `.csv.zst` header above is
the physical parsing contract. NOAA InPort [2024 item 73064][1] documents
release processing and UTC conversion, but its process step does not specify
export-specific field-by-field null/sentinel conversion or complete code
lookup tables. NOAA's [broadcast-points dictionary][3] p.1 is labelled
**2018–2024**, but lists `LAT` before `LON` and `TransceiverClass`; p.2
matches the observed snake-case/longitude-first shape but is labelled
**2025 to present**. It cannot be silently applied to the 2024 export.
NOAA's [FAQ][4] describes COG `360.0` and SOG `102.3` as unavailable and
limits its heading `511` guidance to **pre-2015** data. These are qualified
publisher statements, not a complete 2024 CSV export mapping. InPort's
[2025 item][5] describes 2025 sentinel removal, not proof of the 2024
repackaging policy. Keep all raw strings and source keys; flag blanks,
malformed/out-of-range values and candidate sentinel patterns separately,
not as authoritative converted 2024 nulls. No 2025-present code-domain
filters or blanket 2024 heading `511` conversion. Close this criterion only
with a NOAA/OCM versioned artifact or response tied explicitly to the exact
`csv2/csv2024` exported fields, then reconcile its rules with the header and
negative-test any new normalization. GS-05 stays `in_progress`.

## Reference layers (GS-03, see [reference_layers.md](reference_layers.md))

| Layer | Intended use | Status and limits |
|---|---|---|
| NGA World Port Index (Pub 150) | distance to listed ports | public domain; manual download; listed ports only, not an anchorage mask; `not_acquired` (NGA outage) |
| USACE Principal Ports (BTS NTAD) | PO-approved port-context substitute | no use restrictions (BTS item), national scale, not for local-scale mapping; acknowledge USACE/WCSC and BTS; 150 largest US ports by CY 2023 tonnage as port-limit polygons in EPSG:3857 (converted with the exact spherical inverse); other ports absent, so outside a polygon is `unknown` |
| NOAA OCM Anchorages (InPort 48849) | designated anchorage confound | CC0; US designated areas only (33 CFR + ENCs); informal anchoring not represented; NAD83 |
| Natural Earth 1:10m coastline | display/coastline context | public domain; no authoritative inland-water or nearshore rejection |
| Marine Regions World EEZ v12 | geographic context | CC BY 4.0 with attribution; EEZ includes internal/archipelagic waters; not a coverage proxy |
| GFW Events API | external algorithm agreement | GS-04: token, versions, pagination, comparable event/identity population; not ground truth. Probe status and findings: `docs/gfw_probe.md` |

Acquisition state, checksums, measured CRS and footprints are in `reference_layers.json`. Outside
an acquired footprint the context is `unknown`, never "far from port". Keep reference data and
API caches out of git.

## Sources

[1]: https://www.fisheries.noaa.gov/inport/item/73064
[2]: https://noaaocm.blob.core.windows.net/ais/csv2/csv2024/index.html
[3]: https://coast.noaa.gov/data/marinecadastre/ais/data-dictionary.pdf
[4]: https://coast.noaa.gov/data/marinecadastre/ais/faq.pdf
[5]: https://www.fisheries.noaa.gov/inport/item/77594
