# GS-05 row adapter and source-bound staging — partial implementation

The approved GS-05 → GS-07 **planned** silver position columns, types and
selection rules are in [silver_positions_contract.md](silver_positions_contract.md).
`position_view` is the in-memory reference; merged #49 adds the Spark
projection and bounded one-day silver Parquet read-back on YARN.

`ghost_ships.lake.bronze` is a stdlib reference contract, **not** a lake writer and **not** a completed GS-05 gate. It accepts the frozen 17-column NOAA CSV header and physical source-row ordinal. `source_row_key = SHA256(source_sha256 + ':' + ordinal)` identifies each physical row across reruns; identical duplicates and contradictory same-time positions remain distinct raw evidence. `raw` preserves every field without repair. A usable MMSI/time receipt is preserved in `heard_at` even when its coordinates are missing, sentinel or invalid. Position is only present when both coordinates classify valid. Optional-field flags never erase a receipt.

Quarantine is a **row-level disposition** for wrong field count, unusable MMSI/time, or a valid timestamp outside the file's source day. Each record includes raw values, source key, and reason. The typed local
writer persists `quarantine.parquet`, but no selected HDFS quarantine snapshot
exists. CSV syntax errors, oversized records, wrong header, bad zstd frame
and other unrecoverable decode errors still fail the whole day closed. A consumer **must stage the entire decoded day and verify parser/decoder exit before publishing**; early iterator yields are not publishable snapshots. GS-05 #22: the GS-02 validator now **quarantines cleanly-framed wrong-width and blank records row-by-row** (versioned `quarantine_policy_version`, conserved `structural_disposition` with per-reason counts) instead of failing the whole day, while non-UTF-8, CSV syntax, bad header, decoder failure and a file with no data rows still fail closed. The policy version is part of the source-stage identity so the same bytes under a different policy cannot reuse a stage. No unverified claim that corrupt bytes are recoverable.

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

## Source-bound full-day staging (merged PR #40)

`ghost_ships.lake.stage.stage_day(raw_dir, day, stage_root)` requires a complete,
latest GS-02 validation record and revalidates the archive. It feeds one open
compressed-file descriptor into zstd while hashing those **consumed bytes**,
streams every physical `adapt_row` result into private `rows.jsonl`, and checks
decoder exit, byte digest and exact validated row count before a no-clobber
directory reservation and atomic `.ready` marker. `manifest.json` records the
source-day/hash/snapshot, counts and JSONL SHA-256. A same-source rerun rechecks
the existing stage's file digest, line count, disposition sums and readiness;
conflicting content fails rather than being overwritten. The first local pilot
predated `.ready` and was revalidated and marked ready in a one-time local
migration before this change; **future unready directories are never upgraded
implicitly**. Interrupted
`.staging-*` or unready `date=*` directories remain private for manual
inspection/recovery, **not** published lake data. A partial directory with
rows but no manifest cannot be restaged until its owner resolves it manually;
no cleanup routine deletes evidence.
Supply an explicit byte budget for a new stage; the writer refuses a day whose
JSONL exceeds it and checks available space first. Do not automatically retry
many days: one day consumed 5.38 GB and GS-13 has not approved annual capacity.

Example, from the repo root with an already validated existing NOAA pilot day:

```bash
PYTHONPATH=src python3 -c 'from pathlib import Path; from ghost_ships.lake.stage import stage_day; print(stage_day(Path("data/raw"), "2024-01-02", Path("data/bronze/gs05-stage"), max_stage_bytes=6*1024**3))'
```

**Measured only for 2024-01-02:** 7,292,731 physical rows = 7,292,731 bronze
+ 0 quarantined, 5,384,144,256 private JSONL bytes. Source SHA-256
`43bf674d62fddb69251f891fa2e3d92bcc98b3e764298130a5827b3be62d382d`;
staged JSONL SHA-256 `4ce031efb65bb826b8ea56dcbff8999a9a1cf5243e27b9f3312765fad8bcc5ed`.
The independent rerun read back the same digest and count. This is a local,
verbose **staging** receipt, **not typed bronze/quarantine Parquet or a
published lake snapshot**; it has no global grouping, silver tables, cluster
capacity proof or automatic crash-stage recovery. Do not extrapolate its
storage cost to 366 days or commit its raw rows. The verifier cannot prove
authenticity of the remote publisher or recover a syntactically corrupt source.

Merged PRs #44 and #47 add the **local, private typed bronze/quarantine
Parquet pilot and complete-day source→stage→typed row-value audit** described
in [gs05_typed_bronze_pilot.md](gs05_typed_bronze_pilot.md). One day had zero
real quarantined rows; the quarantine branch was checked synthetically. Neither local typed artifact alone is a selected distributed lake. Merged #49
adds local persisted silver and one-day YARN/HDFS silver read-back (7,292,731
rows per branch, application `_16250`); #51 adds row-level quarantine and
legacy clean-day compatibility (issue #22 closed). GS-05 remains `in_progress`
because HDFS selected-snapshot atomicity/recovery and authoritative 2024-export
sentinel mapping are not verified.

Remaining GS-05 acceptance: atomic HDFS selected-snapshot publish/recovery
bound to decoded rows, authoritative 2024-export NOAA sentinel/code-table
verification (current values remain flags-only), and a verified selection
contract across the source/typed/silver branches. Local POSIX publication,
fixture-tested event IDs/carry and one-day HDFS silver read-back do not prove
those distributed publication gates.

GS-03 is complete via the bounded Principal Ports substitute (WPI not acquired);
this adapter does not consume reference layers. GS-13 has one bounded raw-string-only YARN/HDFS Parquet measurement (see `cluster_capacity_probe.json`) but is **not approved**: typed bronze, silver, gold, spill, snapshots and seasonal scale remain unmeasured.
