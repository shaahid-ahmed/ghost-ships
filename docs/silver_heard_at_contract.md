# GS-05 → GS-06 silver `heard_at` handoff (bounded contract)

Owner: T4 / GS-05. **Proposed for T1/GS-06 review; not yet a persisted or
PO-frozen Spark table.** `ghost_ships.lake.views.project_evidence` now projects a **bounded
in-memory** receipt branch and valid-only `positions` branch from complete input
iteration. This is a field/semantic contract for GS-06, **not** a persisted Spark
or Parquet table. `silver/heard_at/date=YYYY-MM-DD/` is planned, not published.
`max_records` limits physical row count only; it does **not** limit input
bytes or prove source-day completeness. Overflow raises without returning
any partial projection.

| Column | Planned Spark type | Nullable | Meaning |
|---|---|---|---|
| `date` | `StringType` | no | UTC event-day partition (`YYYY-MM-DD`) |
| `source_date` | `StringType` | no | Origin NOAA file date; may differ from a raw event timestamp only in quarantined input |
| `source_file` | `StringType` | no | `ais-<source_date>.csv.zst` basename |
| `source_sha256` | `StringType` | no | Supplied source digest; external manifest/read-back validation still required |
| `source_row_key` | `StringType` | no | Physical row key derived from source digest + ordinal; never deduplicate it away |
| `source_snapshot` | `StringType` | no | Versioned input-set identifier; this adapter checks syntax, **not** manifest membership |
| `schema_version` | `StringType` | no | Frozen physical adapter version |
| `mmsi` | `StringType` | no | Nine-digit usable MMSI from raw source, never numeric |
| `event_time_utc` | `TimestampType` (UTC Spark session) | no | Heard time; in-memory form is canonical `...Z` string |
| `longitude`, `latitude` | `DoubleType` | yes, **both together** | Valid position only; invalid/sentinel coordinates stay in raw bronze with flags and become null here |
| `has_valid_position` | `BooleanType` | no | Whether both usable coordinates exist |
| `qc_flags` | `ArrayType(StringType)` | no | Field-state evidence, e.g. `longitude:sentinel` |
| `same_time_conflict` | `BooleanType` | no | Two or more **distinct valid positioned coordinates** share MMSI+UTC time; all receipts in that group are marked ambiguous |
| `duplicate_multiplicity` | `LongType` | no | Count of exact matching frozen 17-field *raw string tuples* within this bounded source day; separate physical rows/keys remain. Numeric formatting and provider-corrected identity fields are not silently normalized |

A valid MMSI/time report is retained as one `heard_at` row even when its position
is invalid. That row has both coordinates null and `has_valid_position=false`;
position QC must never manufacture an AIS silence. Quarantined rows with unusable
identity/time (or wrong width/outside source day) retain raw evidence in the
quarantine branch but cannot invent a usable receipt. All branches account for
each physical row: `raw = bronze + quarantine`, `bronze = heard_at`, and
`positions ≤ heard_at`. Identical rows keep distinct source keys; contradictory
positions remain separate in both silver branches and must not be arbitrarily
chosen as a Q1 endpoint. `silver/positions` is the existing valid-only contract
in [silver_positions_contract.md](silver_positions_contract.md); T2 derives the spatial cover (H3 or an equivalent; GS-07 uses an equivalent grid).

`project_evidence` exhausts its input before returning, verifies declared
source-day/file/hash/key consistency, re-derives receipt/position/QC/disposition
from each supplied raw field tuple and rejects mismatches or repeated physical
source keys. This re-derivation does **not** authenticate the raw tuple against
the source archive.
When fed `iter_evidence`, late CSV syntax errors fail the projection; neither
function writes to disk. It does not attest that source files were fully
validated, derive a verified snapshot from a manifest, persist quarantine, or
provide annual-scale grouping. Spark schemas, Parquet writing/read-back,
atomic publication and crash recovery remain GS-05 acceptance work.
