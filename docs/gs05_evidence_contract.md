# GS-05 row adapter — partial implementation (2026-11-27)

The approved GS-05 → GS-07 **planned** silver position columns, types and
selection rules are in [silver_positions_contract.md](silver_positions_contract.md).
`position_view` implements only the in-memory valid-position projection; the
Spark/Parquet table is not yet present.

`ghost_ships.lake.bronze` is a stdlib reference contract, **not** a lake writer and **not** a completed GS-05 gate. It accepts the frozen 17-column NOAA CSV header and physical source-row ordinal. `source_row_key = SHA256(source_sha256 + ':' + ordinal)` identifies each physical row across reruns; identical duplicates and contradictory same-time positions remain distinct raw evidence. `raw` preserves every field without repair. A usable MMSI/time receipt is preserved in `heard_at` even when its coordinates are missing, sentinel or invalid. Position is only present when both coordinates classify valid. Optional-field flags never erase a receipt.

Quarantine is a **row-level disposition in memory** for wrong field count, unusable MMSI/time, or a valid timestamp outside the file's source day. Each record includes raw values, source key, and reason; there is no persistent quarantine sink yet. CSV syntax errors, oversized records, wrong header, bad zstd frame and other unrecoverable decode errors still fail the whole day closed. A consumer **must stage the entire decoded day and verify parser/decoder exit before publishing**; early iterator yields are not publishable snapshots. The existing GS-02 validator still rejects malformed-width rows and non-UTF8 as a whole-day integrity failure: follow-up #22 remains open. No unverified claim that corrupt bytes are recoverable.

Verified locally at the original November 27 adapter review: 14 adapter tests and 147 total stdlib tests; on the actual 2024-01-02 `.csv.zst` **first 1,000 rows only**: 1,000 bronze, 1,000 receipts, 1,000 positions, 1,000 unique source keys. This was a prefix check for the *adapter*, **not** a full-day typed-bronze, persistent Parquet or annual run. A separate full-day raw-string-only Spark/HDFS probe is recorded in `cluster_capacity_probe.json`.

## Bounded GS-05 receipt and conflict projection (2026-12-06)

`ghost_ships.lake.views.project_evidence` now exhausts an explicitly bounded
in-memory input before exposing any projection. Twelve focused new tests cover
invalid-position receipts, exact raw-tuple multiplicity with distinct physical
keys, contradictory same-time positioned fixes flagged on **every** receipt in
the group, declared source-day/hash/key consistency, raw-derived field
verification, iterator-mutation isolation and stable
[`silver/heard_at` columns](silver_heard_at_contract.md). The full local suite
ran **354 tests (10 Spark tests skipped)** after rebasing onto merged PR #33. The projection returns bronze,
quarantine, heard-at and valid-only position rows with asserted accounting;
it never publishes these arrays, is not designed or verified for full-day/year
scale, and does not attest that the supplied hash or snapshot came from a
verified manifest. An invalid coordinate remains heard, not a manufactured
AIS silence.

`ghost_ships.lake.source.verify_input_set` independently rechecks a nonempty,
distinct set of 2024 daily compressed archives using the **latest** GS-02
manifest outcome per day. It requires the expected NOAA URL, basename, matching
positive byte counts, strong acquisition ETag, matching recorded archive/validation
paths, original exhaustive validation metadata, and current
full-file SHA-256/decode/CSV validation and row counts. A shared manifest lock
excludes cooperating GS-02 appends during validation; a final reread detects a
non-cooperating append before return. It returns sorted
per-day hashes/counts and the order-independent Q1-compatible source snapshot
identifier. A failed latest record, foreign URL, changed archive/row count,
missing day or duplicate requested day fails closed. Eight synthetic compressed
fixture tests cover these cases, including manifest appends, paths and ETags.
The verifier neither writes nor attests the
provenance of *arbitrary rows* supplied to `project_evidence`: that still needs
a decoder-to-lake binding. An ingest manifest cannot itself prove remote
publisher authenticity.

Remaining GS-05 acceptance: **persisted, typed** bronze/silver/quarantine Parquet with exact full-day row conservation and read-back, authoritative NOAA sentinel/code-table check (current values are flags-only), year/day carry state, config validation, a published snapshot bound to decoded source rows, global Spark conflict/duplicate grouping, atomic snapshot pointer and crash/rerun recovery, source adapters, and provisional-alert/final-event ID late merges. GS-03 port context remains unfinished; this adapter does not consume reference layers. GS-13 has one bounded raw-string-only YARN/HDFS Parquet measurement (see `cluster_capacity_probe.json`) but is **not approved**: typed bronze, silver, gold, spill, snapshots and seasonal scale remain unmeasured.
