# GS-05 → GS-07 silver position handoff (PO decision)

The product owner approved this design in response to the GS-07 question on issue #6.
**Contract approved; persisted Spark/Parquet implementation not yet built.** The
`ghost_ships.lake.bronze.position_view` in-memory adapter pins the field names and
absence of H3 so T2 can develop fixtures. T4 must still implement a versioned,
validated `silver/positions/date=YYYY-MM-DD/` dataset and `silver/heard_at`.

| Column | Planned Spark type | Nullable | Semantics |
|---|---|---|---|
| `date` | `StringType` (`YYYY-MM-DD`) | no | UTC event-date partition, matching `configs/config.yaml` `partition_cols: [date]` |
| `source_date` | `StringType` (`YYYY-MM-DD`) | no | Origin NOAA file date, not inferred from ingestion clock |
| `source_file` | `StringType` | no | Basename `ais-YYYY-MM-DD.csv.zst` |
| `source_sha256` | `StringType` (64 lowercase hex) | no | Verified raw object digest |
| `source_row_key` | `StringType` (64 lowercase hex) | no | Stable identity from raw digest + physical data-row ordinal; identical rows stay traceable |
| `source_snapshot` | `StringType` (64 lowercase hex) | no | Identifier from a verified input set; `verify_input_set` revalidates archives and computes it, but decoder-to-projected-row binding and publication are pending |
| `schema_version` | `StringType` | no | Version of the physical source/adapter contract |
| `mmsi` | `StringType` | no | Nine-digit identifier; never numeric or silently repaired |
| `event_time_utc` | `TimestampType` (UTC Spark session) | no | Source timestamp parsed as UTC; in-memory adapter emits canonical ISO `...Z` string |
| `longitude` | `DoubleType` | no | Valid source longitude in [-180, 180] |
| `latitude` | `DoubleType` | no | Valid source latitude in [-90, 90] |
| `sog_knots` | `DoubleType` | **yes** | Reported speed; invalid/missing/sentinel means null, never zero or imputed speed |
| `qc_flags` | `ArrayType(StringType)` | no | Original field classification flags, including optional-field nulls; empty list when none |
| `same_time_conflict` | `BooleanType` | no | Explicitly computed for contradictory positioned fixes with same MMSI/time; both rows remain, no lexicographic winner |
| `duplicate_multiplicity` | `LongType` | no | Count of exact matching frozen 17-field raw-string tuples in the bounded in-memory projection; distinct physical row keys remain. No unapproved numeric/identity normalization |

**T4 selection:** `silver/positions` contains only rows with usable MMSI/time and
valid longitude/latitude. Invalid-position reports remain in raw bronze and
`silver/heard_at` (with `source_row_key` and UTC time); position QC must never
manufacture silence. Quarantined malformed identity/time rows are separately counted
and preserved. Conflicting positioned fixes remain in the position evidence with
`same_time_conflict=true`; GS-07 must treat those as ambiguous/unknown rather than
silently choosing a fix or counting a confident contact. Missing SOG likewise
cannot satisfy the slow-speed criterion. The exact treatment of unknown contact
windows belongs to GS-07 tests and report.

**T2 responsibility:** derive `h3_cell` (at `h3_resolution`) or an equivalent
conservative spatial cover inside GS-07, with a brute-force parity fixture. By PO
decision on #8, GS-07 uses the equivalent cover and does not read `h3_resolution`. H3 is **not a stored GS-05 position column**; a candidate-index cache
may be versioned separately by GS-07. Port/anchorage context is a separate
GS-03 reference join and remains `unknown` when the layer is unavailable; it
is not a reason to invent "far from port".

**Current implementation limit:** `position_view` checks the presence/shape of
the source snapshot, file name, explicit conflict flag and positive multiplicity,
returns no position row for invalid geometry, and keeps nullable SOG and QC flags.
`project_evidence` now derives both [heard-at](silver_heard_at_contract.md) and
valid-only position rows from a bounded, fully consumed in-memory iterable;
identical raw tuples receive multiplicity and distinct valid same-time positions
receive conflict flags without losing any receipt or physical source key.
This is **not** global Spark grouping, archive-to-decoded-row attestation,
Spark type casting, persisted Parquet, quarantine publication or read-back
parity. `verify_input_set` computes an input-set ID from revalidated archives;
it cannot establish that arbitrary adapter rows came from them. T2 can build
encounter fixtures against this interface; GS-07 lake integration remains
dependent on GS-05 acceptance.
