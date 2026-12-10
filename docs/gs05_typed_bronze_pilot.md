# GS-05 local typed bronze/quarantine Parquet pilot (partial)

Owner T4. This optional **one-day local** writer consumes only a ready,
source-bound JSONL stage made by `lake.stage.stage_day` (PR #40). It revalidates
the source manifest/archive and reads back the staged JSONL checksum and row
count before conversion. The output is a private typed bronze/quarantine
pilot, **not** a published lake, not silver and not a Spark/HDFS run.

## Physical schema

Both Parquet files have the same schema. `bronze.parquet` holds usable MMSI/time
receipts even if coordinates are invalid; `quarantine.parquet` holds unusable
identity/time and outside-source-date records. It has a `raw_fields` column
capable of representing malformed-width rows, but **the current verified
`stage_day` path rejects any wrong-width source day before conversion**; that
row-level recovery is not yet implemented. Each row retains
`source_date`, `source_file`, compressed `source_sha256`, `source_snapshot`,
`source_row_key`, positive `source_ordinal`, `schema_version`, `disposition`,
`reason`, `mmsi` (nullable), `event_time_utc` (nullable UTC microsecond timestamp),
`has_valid_position`, `qc_flags`, `raw_fields` for wrong-width records, and
**all 17** frozen columns as `raw_<name>` strings without normalization.
For each numeric field there is also `parsed_<name>`: nullable `int64` for
heading/vessel_type/status/cargo and nullable `double` for the others, populated
only when the frozen GS-02 classifier says `valid`. Candidate sentinel values
remain raw and flagged, while their `parsed_*` value is null **under the
provisional classifier**—not an authoritative NOAA 2024 null mapping. Even a
classifier-valid integer outside `int64` fails the day closed with raw staging
retained; it is not silently truncated or wrapped. A bad
longitude can have a valid parsed latitude but `has_valid_position=false`;
there is no fabricated position or missing-receipt inference.

A valid timestamp outside the source-file day is quarantined with its original
`raw_base_date_time`; it has no usable `event_time_utc`/`mmsi` in bronze. A
cross-day gap consumer must count this as an explicit source-day quarantine/
unknown carry, **not** as evidence of AIS silence. Silver/year-day carry rules
remain open. Exact duplicate and conflicting physical raw rows keep separate
ordinals/keys; this writer does **not** compute multiplicity or conflict flags.

Rows are streamed in explicit batches through a hash-locked optional PyArrow
profile (`requirements-parquet.lock`, PyArrow 24.0.0, local Python 3.11/3.12).
Core dependencies and NYU cluster Spark remain unchanged. An output byte budget
and available-space check are required. The output manifest records branch
counts, receipt/valid-position counts, quarantine reason counts, source and
stage digests, schema digest and Parquet file checksums; the writer **checks**
the footer row counts and schema rather than storing separate footer fields.
Synthetic fixtures read actual Parquet values, but the full-day path does not
yet compare every decoded Parquet value to the staged JSONL values. Reruns
verify the file digests rather than overwriting. Readiness uses a no-clobber
directory and `.ready` marker.
An interrupted or unready directory is preserved for manual inspection, never
automatically promoted. No raw source or staging evidence is deleted.

Run only after `stage_day` has produced a ready day, from a checkout with
`data/raw/` and the ignored stage at `data/bronze/gs05-stage/`:

```bash
make setup  # ignored .venv, hash-locked core
.venv/bin/python -m pip install --require-hashes -r requirements-parquet.lock
PYTHONPATH=src .venv/bin/python -c 'from pathlib import Path; from ghost_ships.lake.parquet_day import write_typed_day; print(write_typed_day(Path("data/raw"), "2024-01-02", Path("data/bronze/gs05-stage"), Path("data/bronze/typed-pilot-reviewed"), batch_rows=50000, max_output_bytes=2*1024**3))'
```

The first full-day local conversion on 2024-01-02 returned 7,292,731 bronze
rows, 0 quarantine rows, **669,366,909 total Parquet bytes** and **1,251.1 s**
for source/stage revalidation, conversion and footer/checksum read-back. The
ready marker and both file hashes matched the output manifest; both Parquet
footers had 42 typed fields and the declared row counts. The run used the
initial writer revision **before** the audit changes that added derived-field
revalidation, integer overflow rejection, reason/receipt counts, private
permissions and batch bounds. Those fixes pass synthetic tests, but a
full-day run of the final revision is still outstanding; this measurement is
not cluster throughput or full-day row-value parity. The original output is
retained privately for audit, not silently rewritten or called a published lake.

The batch size and byte cap are **explicit local operational budgets**;
`batch_rows` is refused above 100,000 to avoid unbounded Python buffers.
The final directory is private (`0700`, with files `0600`); successful
temporary directories are removed only after the ready marker is durable.
This is not a hard upper bound on Arrow/Python process memory, nor a validated
scientific threshold or approval for other days. The source
archive stays immutable; both output directories are gitignored. Never commit
raw rows, API responses, tokens or Parquet files. Do not run all 366 days from
this example: it has no distributed spill/replication or annual capacity gate.

## Still open

The typed writer has no global exact-duplicate/conflict aggregation and does
not publish `silver/heard_at` or valid-only `silver/positions`. It does not
verify authoritative NOAA sentinel/code tables, build year/day carry, implement
versioned event IDs, or atomically select a published lake snapshot. The local
`source_snapshot` derives from one verified source day; consumers must not
mistake a pilot readiness marker for a selected cross-day lake manifest.
GS-05 and GS-13 remain in progress.
