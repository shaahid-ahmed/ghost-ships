# Ghost Ships

**Evidence-preserving AIS anomaly analysis with Apache Spark and Hadoop.**
CS-GY 6513 · Big Data · NYU · Fall 2026

We study coverage-qualified AIS gaps, sustained vessel proximity and position/identity
inconsistencies in the published MarineCadastre 2024 release. Findings are **candidates for
review—not proof of intent, illegal activity or physical transfers**.

> **Current stage: GS-00 through GS-09, GS-11, GS-12, GS-13 and GS-16 are completed.** The full-year lake and deployed demo are not complete. This README describes the branch you are viewing; work in a pending PR reaches `main` only after approval, required checks and merge.

## What works today

| Component | Verified result | Still missing |
|---|---|---|
| Source inventory | Metadata probe reached all 366 daily files; 83.69 GiB compressed | Full-year bodies have not been downloaded or validated |
| Pilot ingestion | **Completed** — 3/3 contiguous days validated via integrated zstd decode and exhaustive CSV parsing (21,873,664 rows; 594,421,628 bytes; headers frozen; QC/receipt dispositions conserved; budgets and ETag/If-Match binding enforced; locks and no-clobber publication). See `docs/pilot_verification.json` | None for the pilot scope; full-year and Parquet sizing remain GS-05/GS-13 |
| NYU execution | **Completed** — packaged project ZIP + private venv archived to executors, imported on two partitions in **one container on `nyu-dataproc-w-0`** (not multiple worker hosts), HDFS layer/checkpoint URIs rooted, checkpoint streaming verified (applications 1788279331828_8374 and _8390 SUCCEEDED). See `docs/runtime_verification.json` | GS-06 Q1 ran on YARN from raw HDFS inputs; no full-year lake or deployed demo |
| Reference layers (GS-03) | **Completed**. Fetch/register tooling, measured CRS/footprint/version metadata and explicit `unknown` coverage; 32 offline tests. Anchorages, coastline, EEZ and the PO-approved USACE Principal Ports substitute acquired: 150 port-limit polygons (448 rings) in EPSG:3857, converted to WGS 84 with the exact spherical inverse; version CY 2023 and footprint measured from the service files; the feature set is checked against the service's own ID list and count (whole layer), metadata and item terms are validated before anything is published, checksums recorded | World Port Index still `not_acquired` (NGA outage). Principal Ports lists only the 150 largest US ports, so missing port context stays `unknown`, never "far from port". Not yet wired into GS-07. See `docs/reference_layers.md` |
| Pilot validation throughput / owner quota plan (#23) | Fresh three-day local validation: **21,873,664 rows / 594,421,628 compressed B in 283.37 s wall** (77,191 rows/s), Python 3.12.10, all days validated; timing aggregate in `docs/pilot_validation_timing_2026-12-12.json`. Jan-2 silver HDFS read-back: `heard_at` **586,036,263 B**, `positions` **589,372,976 B**. A 366×Jan-2 stress scenario plus listed raw exceeds one 500 GiB home quota. The PO chose a **five-person per-owner date-shard design**, preserving all 366 days. See `docs/capacity_worksheet.md`, which now also records a second cluster throughput sample (Q1 dev-month #48: 425,692,758 rows read/parsed in 1,272 s ≈ 334,638 rows/s, runner-reported, parsing-bound) and a real per-owner HDFS footprint datapoint (11.0 G at replication 1 in one home, author-reported). | Only PO quota verified; other owners' space/access/consent, shared HDFS headroom, seasonal sizes, ACLs and atomic selected index not verified. This is a plan, not GS-13 approval; GS-14 must not bulk ingest |
| GS-05 source-bound stage (historical first step) | In addition to the bounded in-memory evidence adapter, `stage_day` consumes one **complete** verified 2024 archive through zstd, hashes the compressed bytes fed to the decoder and preserves every physical adapted row in private JSONL. On 2024-01-02 it staged **7,292,731 rows** (0 quarantine) in **5,384,144,256 JSONL bytes**, with read-back digest. See `docs/gs05_evidence_contract.md` | This verbose local JSONL alone is not typed Parquet, selected silver or annual capacity evidence; the subsequent typed/silver work is recorded in the next rows |
| GS-05 local typed bronze/quarantine (merged PRs #44/#47) | `write_typed_day` reads a fully verified source-bound JSONL day and writes bounded, private `bronze.parquet` and `quarantine.parquet` with all 17 raw strings, nullable parsed numeric fields, UTC receipt timestamps, per-row provenance/QC, an aggregate manifest and no-clobber readiness marker. Synthetic cases conserve rows across sentinel coordinates, exact duplicates and outside-source-day quarantine. An initial Jan 2 local run produced 7,292,731 bronze rows, 0 quarantine and 669,366,909 Parquet bytes. The **final audited writer** independently reran the complete day under a new private output root: the same counts/bytes in **609.87 s** including source/stage revalidation, write and checksum/footer checks; rerun verified both file digests and the ready marker. A new read-only `verify_typed_day` compares each decoded Parquet value to the stage, re-decodes and consumed-byte-hashes the source archive, and rejects forged aggregates/stage changes in synthetic tests; its complete-day 2024-01-02 audit matched **7,292,731/7,292,731 rows** in **1,470.96 s** including all read-backs (zero real quarantine; synthetic quarantine parity only). See the [identifier-free aggregate](docs/gs05_parity_2024-01-02.json). Uses an optional, hash-locked PyArrow profile; see `docs/gs05_typed_bronze_pilot.md` | This local typed pilot alone is not selected HDFS publication; subsequent silver grouping is recorded below. It does not verify NOAA export-specific sentinel codes or prove annual capacity |
| GS-05 silver projection + local silver day, event IDs, publication, HDFS plan (merged #49) | A bounded, read-only **Spark** projection (`silver_spark.project_silver_day`) groups a complete typed bronze day into `heard_at` (every usable receipt, invalid coordinates kept as null) and `positions` (valid-coordinate rows only) with global exact-raw-tuple `duplicate_multiplicity` and same-MMSI/time `same_time_conflict`, rejecting forged provenance or typed/raw mismatch. `silver_day.write_silver_day` re-runs the full source-bound typed parity audit, then persists both branches as private Parquet with per-file checksums, a manifest, read-back of exact counts/schema, a no-clobber destination and a ready marker written only after an fsync of durable contents (crash before the marker leaves an unready day for manual recovery). `event_identity` gives deterministic scope-bound alert/final IDs, provisional→final late-merge mapping and contiguous UTC day carry (incl. Dec 31→Jan 1, missing days marked unknown). `publication` is a local POSIX atomic selected-snapshot publisher/recovery primitive. `distributed_day` plans a fail-closed one-day HDFS handoff (source digests, typed schema, counts, target URIs) without any cluster write. At #49 head, pinned Python 3.11/PySpark 3.5.3/PyArrow 24 ran 34 Spark tests + 573 total; current suite is verified separately in CI. **Cluster-verified one-day run:** the Jan-2 typed bronze was uploaded to HDFS and `project_silver_day` ran on **YARN** (`application_1788279331828_16250`, `master=yarn`, 4 executors, Spark 3.5.3), writing both silver branches to HDFS and reading each back at exactly **7,292,731 `heard_at` / 7,292,731 `positions`** with the frozen 15-column schema (1.1 GiB output; `yarn application -status` independently reports FINISHED/SUCCEEDED). See `scripts/gs05_silver_day_yarn.py`, `docs/gs05_silver_day_yarn_run.json`, `docs/gs05_silver_day_yarn_status.txt` and `docs/gs05_evidence_contract.md` | At the #49 merge this was **not yet** a published HDFS lake; selected-snapshot publication is now recorded in the new rows below. Still no full-year run, replication/spill measurement or GS-13 capacity approval; row-level quarantine merged in #51 (issue #22 closed); the authoritative 2024-export sentinel/code authority is now **resolved** (this PR) |
| GS-05 source-value convention — 2024 sentinel/code authority resolved + real quarantine evidence (this PR) | Closes GS-05's two remaining acceptance residuals. **(1) Sentinel/code authority:** NOAA's data dictionary (updated 2026-07-31) publishes an explicit `Valid Domain` + `Null Allowed` table only for the **2025-present** Marine Cadastre schema; the real `csv2/csv2024` daily files match that schema field-for-field. A full-file scan of **four seasonally-spread real 2024 days (33,923,300 rows**, `scripts/gs05_source_convention_scan.py`, `docs/gs05_source_convention_scan.json`) shows unavailability is represented **only as blank/null** — the legacy in-band sentinels `102.3`/`360.0`/`511` (and `181`/`91`) occur **0 times** and there are **0** out-of-domain values; `validation.py` now records the resolved policy (blank=`missing`; legacy sentinels kept as a defensive flag, raw never repaired). **(2) Quarantine parity:** the same scan finds **0** structurally-malformed rows (every row parses to exactly 17 fields) across all four days, so the row-level quarantine branch is a defensive fail-safe with no real 2024 rows to parity-test — fixtures remain its only exercise, which is now the documented, measured reason, not a gap. | **Caveat:** NOAA labels the authoritative-domain table "2025 to present" and has not re-labeled the re-exported 2024 dailies, so this rests on measured schema+convention conformance of the actual files + the FAQ's sentinel scoping, not an explicit NOAA 2024 statement. No code-table domain is applied as a rejection filter. Four days are not all 366; a day with malformed rows, if one exists, would still exercise quarantine on real data |
| GS-05 HDFS selected-generation protocol (first slice of this PR) | New `lake.hdfs_publication` coordinates a caller-supplied remote generation verifier and injected atomic-overwrite backend, rejects links/ambiguous URIs, and preserves crash artifacts; synthetic tests exercise reruns and interrupted pointers. It accepts only a backend with link-aware status and a cross-host lock. | This row describes the protocol alone; the real adapter, on-cluster checks and one-day selected generation are recorded in the next rows. No full-year or multi-user selected index is claimed. |
| GS-05 real HDFS backend for the selected-generation protocol (this branch) | New `lake.hdfs_backend.HdfsBackend` is a concrete, link-aware backend for the `lake.hdfs_publication` protocol (it does **not** reimplement the protocol logic), reaching a real Hadoop `FileContext` through the PySpark JVM gateway: link-aware `lstat` via `getFileLinkStatus`, exclusive create, same-filesystem rename with and without `Options.Rename.OVERWRITE`, and a namenode-arbitrated exclusive-create lock. Targeted tests (`tests/test_lake_hdfs_backend.py`, RED→GREEN) run the actual protocol through the adapter against an in-process FileContext emulation with real OS symlinks. **Bounded on-cluster check** (`scripts/gs05_hdfs_backend_cluster_check.py`, `local[1]` driver on `nyu-dataproc-m`, tiny KB files under the caller's own HDFS home, all removed after) PROVED on real HDFS (Hadoop 3.3.6): an **atomic selected-pointer swap** via same-directory overwrite rename (old bytes fully replaced, no `.selected.pending` residue), **crash/recovery** (an interrupted publish before the pointer move kept the prior selection intact and non-corrupt; a rerun recovered to the new generation), the all-or-nothing cross-directory generation rename, and single-process **exclusive-create lock** mutual exclusion. See `docs/gs05_hdfs_backend_cluster_run.json`. | This HDFS has **symlinks disabled server-side** (`createSymlink` → "Symlinks not supported"), so end-to-end symlink *rejection* is proven only by the local emulation, not by a real HDFS symlink; the namespace is inherently link-free. **True simultaneous multi-host lock contention was NOT executed** (single-process acquire/block/release only) and a crashed holder's stale lock is not reclaimed — an unproven backend obligation. A pre-submit read-back hash does not prove bytes a later worker consumes. No full-year run or GS-13 capacity approval. GS-05 acceptance is now met (see the completion row below); this caveat is carried forward as out-of-acceptance. |
| GS-05 end-to-end published one-day lake (real silver generation, this branch) | `scripts/gs05_publish_silver_day.py` staged the **real** one-day silver generation from the merged #49 YARN run (`silver-runs/20261212T011353Z/{heard_at,positions}`, 7,292,731 rows each) as an immutable copy and **published + atomically selected** it through the real `hdfs_publication` protocol driven by the real `HdfsBackend` against the live namenode, then read the SELECTED generation back with Spark. Independently confirmed on HDFS (original run status `passed` under its **limited post-selection gates**, `docs/gs05_publish_silver_day_run.json`): `silver-lake/selected.json` → generation `silver-2024-01-02` (manifest `a4e4a8a8…`, source snapshot `99d28685…`); both branches read back at **7,292,731** rows, but the runner checked only the `positions` schema **after** selection; the content-bound manifest digest stable across the cross-directory rename; staging consumed; original silver-run left intact. | One bounded day under the caller's own home — **not** a full-year lake, GS-13 capacity approval, or an AIS analysis. The manifest digest binds `(relpath, length, HDFS checksum)`, not an immutability lease over the bytes a later worker streams. GS-05 acceptance is now met (see the completion row below); this caveat is carried forward as out-of-acceptance. |
| GS-05 pre-selection source-bound publication (review fix, this branch) | On a **fresh**, no-clobber HDFS root, `scripts/gs05_publish_silver_day.py` now validates both persisted `heard_at` and `positions` tables **before** the selected pointer can move: `_SUCCESS` markers; 7,292,731 rows each; both exact frozen 15-column schemas; every row's `date`/`source_date` = `2024-01-02`, `source_file` = `ais-2024-01-02.csv.zst`, `source_snapshot` = `99d28685…`, and `source_sha256` = `43bf674d…`. Missing HDFS checksums fail closed. Local regression tests reject malformed schema, snapshot and counts before selection. **Live cluster run status `passed`** on `silver-lake-reviewed-2024-01-02`: raw runner JSON in `docs/gs05_publish_silver_day_preverified_run.json` records `preselection_verified=true`, `postselection_verified=true`, both schemas and exact counts; independent pointer and HDFS count read-back confirmed 36 generation files / 1,175,409,239 B, original YARN run intact. | One bounded day, not a full-year lake or GS-13 approval; row labels consistent with the declared #49 receipt are **not independent authentication of the NOAA raw bytes** or an immutability lease for future workers. Prior run evidence is historical and had weaker gates; do not use it as pre-selection proof. |
| GS-05 row-level quarantine vs fail-closed (#22) | `validation.py` now quarantines **cleanly-framed wrong-width and blank records row-by-row** instead of failing the whole day: the report carries a versioned `quarantine_policy_version` and a conserved `structural_disposition` (`bronze_candidate` + `quarantine` = `row_count`, with per-reason `blank_record`/`wrong_field_count` counts). `verify_input_set`/`stage_day` accept the policy and fold its version into the source-stage identity (same bytes under a different policy cannot reuse a stage). **Backward-compatible:** an ingest record validated before this policy (only `format_valid: true`, no structural fields) is accepted as the v1 result with zero quarantine, and a pre-existing clean stage is not forced to re-stage — so already-ingested days (e.g. 2024-02-05, the 2024-01-02 chain) still verify; re-validation only changes a day that actually had wrong-width/blank rows (which never validated before). `stage_day` emits each quarantined record as a physical row with its raw fields, ordinal, source key and reason — counts conserved as `bronze` + `quarantine`. Non-UTF-8, CSV syntax errors, a bad header, decoder failure and a file with no data rows still **fail the day closed** (non-UTF-8 row recovery is deliberately fail-closed pending a byte-level framer). See `docs/gs05_evidence_contract.md` | Non-UTF-8 and ambiguous/oversized records are not row-recoverable (fail-closed by design); quarantine records carry parsed-field + ordinal provenance, not yet a decompressed byte-span; no persistent quarantine Parquet sink beyond the typed `quarantine.parquet` writer |
| **GS-05 — COMPLETED (#62; this row)** | All GS-05 acceptance criteria are met: QC/evidence branches conserve rows; exact-duplicate vs same-time-conflict, year/day carry, config validation and scope-bound stable IDs are fixture-covered; **atomic selected-snapshot publish + crash/rerun recovery** were proven on real HDFS (#55); a bad-coordinate receipt is retained in `heard_at` (never silence); row-level **quarantine vs fail-closed** is implemented (#51); and the previously-open **2024-export sentinel/code authority** + **real quarantine parity** are resolved on a measured basis by a 4-day, 33.9M-row real-file scan (#62). Issue #6 closed on this completion. | **Carried forward as out-of-acceptance** (GS-13/GS-14/ops, not GS-05 gates): no full-year lake run; no GS-13 capacity approval; true simultaneous multi-host lock contention and stale-lock reclaim unproven; the manifest digest is not an immutability lease over later-streamed bytes |
| GS-13 capacity probe | Full Jan 2 raw-strings-only Parquet: local PyArrow 204,129,962 B; **Spark/YARN/HDFS 170,169,578 B at replication 1, 7,292,731 read-back rows, application `_8979` SUCCEEDED**; see `docs/cluster_capacity_probe.json` | Not typed bronze, representative seasonal throughput, replicated snapshots/spill, silver/gold, or annual approval |
| GS-13 owner-shard capacity planner (this PR) | `lake.shard_plan.plan_owner_shards` is a pure, deterministic, fail-closed planner for the PO's per-owner-quota sharding of the approved 366-day scope: it requires explicit measured **physical HDFS peak** bytes per day (raw, typed bronze, quarantine, silver, gold, checkpoints, replication overhead, old/new snapshot coexistence), five individually measured owner quotas/free/**already-used home bytes**/headroom for a full year, and a shared-filesystem free + reserve cap; it packs largest-day-first (best-fit, a deterministic heuristic) and returns date→owner assignments with per-owner totals, each owner input carrying a syntactically validated, non-future measurement date (not independent proof). The binding per-owner ceiling is `min(quota − used, free) − reserved_headroom`, so a home already holding bytes (e.g. 14 GiB of a 500 GiB quota) is only planned for what it can still accept, never the full quota. 19 tests cover a synthetic 366-day year, skew, missing/duplicate dates, unknown/private quotas, quota-as-binding-limit, existing-usage-as-binding-limit, best-fit-vs-worst-fit placement, impossible/future/naive measurement stamps, unmeasured owners and every capacity cap | **A capacity fit is explicitly `*_not_approval`, not a run authorization.** Packing is heuristic, so a refusal means no fit was found by largest-first packing — **not** proof capacity is insufficient. Tests use synthetic byte estimates; real per-owner quotas, used bytes, seasonal typed/silver/gold sizes, local spill/scratch, cross-owner ACLs and the atomic selected index are still unverified. Local scratch is outside HDFS quotas and gated separately |
| GS-13 measured full-year capacity projection | `scripts/gs13_capacity_projection.py` feeds the planner with **real measured physical-HDFS bytes** (2024-01-02 anchor at replication 1: raw 198,321,651; typed bronze 669,366,909; silver 1,175,409,239 B; quarantine 0) scaled by a per-day row model over four measured seasonal days, and tests the 366-day lake against **measured cluster free space** (`hdfs dfs -df /`: 3.9 TiB total, **1.29 TiB free**, 63% used, re-measured 2026-12-14). Key finding: at peak measured row sizing and R1, **full retention on a fresh first publish or with per-day cleanup (~940 GiB steady-state) fits** the measured cluster-free snapshot (100 GiB reserve kept separate). One retained old generation per day (1,480.6 GiB) or R3 (2,819.7 GiB) exceeds free. **PO decisions recorded** (2026-12-14): seasonal sample of 4 days accepted (peak worst case); replication R=1; cleanup policy decided (must be implemented and tested before GS-14 authorises multi-day ingestion); other-owner quotas, gold sizing and cluster re-measurement are GS-14 stop gates, not GS-13 blockers. HDFS principals confirmed from `/user` listing. Receipt `docs/gs13_capacity_projection.json`; decisions in `docs/capacity_worksheet.md`. **GS-13 completed.** | Fit is `capacity_fit_only_NOT_approval`; GS-14 must verify each stop gate before the PO issues a run-release decision. Only 4 of 366 days' rows and one day's stage bytes measured; gold = 0 (not built); checkpoints = 0 (local scratch); sn4272 directly measured (2026-12-14); ak12486 author-reported 13.9 G used (approximated); three owners' homes private — each must run `hdfs dfs -count -q` themselves |
| Q1 gap detector (GS-06) | Single-node reference: heard_at gaps, distinct-peer coverage, prior-only baseline, supported/coverage_drop/unknown, censoring, chunk parity; raw-file pilot runner (`scripts/q1_pilot_run.py`) with source-hash snapshot identity and full event accounting; 41 tests. **PySpark partitioned detector** (`coverage_gaps_spark`): MMSI-partitioned windows, bin x latitude-band peer join, shared decision code; 7 exact-parity tests vs the oracle (all scenarios, random multi-vessel data, 1/4/7 partitions, built-in vs UDF distance) | First real pilot (2024-02-05, NY Bight, detector 0.2): 89 supported / 0 coverage_drop / 5 unknown, mostly stationary vessels. Spark matches the oracle on all 2,640 real pilot events, locally (`docs/q1_spark_parity.json`) and **on YARN from the raw days on HDFS** (`application_1788279331828_14660`: Spark hashes the bytes it parses and they equal the oracle's sources; same 1,211,646 receipts and per-day counts, 0 event differences; `scripts/run_q1_spark_yarn.sh`, `docs/q1_spark_yarn_run.json`). **Injected-omission controls** on the same real traffic (`docs/q1_injected_controls.json`, verdict `passed`, full 30 near / 10 far selection): 40/40 injected gaps recovered exactly; focal-only and local-outage classes all equal an independent reference prediction; all 28 adequately covered gaps went `supported` -> `coverage_drop` when the neighbourhood was also silenced (the other 2 `unknown`, `sparse_peers`, as predicted); missing day, empty baseline and far endpoints always `unknown`. These pilot results are one evaluation day and region (the February dev month is the row below); not yet run on the lake, no scaling measurement. **Lake reader** (`q1_silver_input`): Q1 input from GS-05 `silver/heard_at`, same receipts and events as the raw-file path on GS-05's own projection of the test files (Python and Spark), stricter where documented. On one real published day (2024-01-02, YARN `application_1788279331828_16489`) all 7,292,731 heard_at rows passed its checks and both paths kept the same 281,634 receipts (`docs/q1_silver_real_check_2024-01-02.json`); no multi-day silver window exists yet, so no Q1 run from the lake. See `docs/q1_coverage_gaps.md` |
| Close-pair extraction (GS-07) | **Completed (PR #70, PO-approved): every acceptance clause has a merged test or run.** The completion section of `docs/implementation_progress.md` maps each clause to its evidence. Pure-Python reference implementation (`ghost_ships.detectors.close_pairs`) that consumes the GS-05 silver-positions contract through `fix_from_position`. All 15 columns are validated: nine-digit MMSI, hex row/snapshot/source keys, schema version, date partition, and a `source_date` that is a real day matching `source_file` (a source day differing from the event day is kept as evidence, not rejected). Its covering matches brute force exactly on synthetic fixtures, including poles, the antimeridian and cell/time-bin edges. **Spatial cover (PO decision on #8):** the equivalent conservative grid (latitude bands, longitude cells, time bins, then exact distance) is accepted in place of H3, so the GS-07 acceptance text now reads "H3 or an equivalent conservative cover, with brute-force parity"; `h3_resolution` stays in config but GS-07 does not read it. The PO set the remaining gate for completing GS-07 as real-data parity across the whole 2024-01-02 day on YARN. The GS-05 handoff sentence now says the spatial cover (H3 or an equivalent) is derived in GS-07, as authorized by the PO on #8. The guarded whole-day run below met that gate on one bounded day. It shows the search is exact, not that the detector is accurate. Durations and gaps use report-time bounds, so the 60 s tolerance never counts as observed time. Same-time conflicts and missing SOG produce `unknown` segments, never candidates. Windowed runs equal a single pass even when windows are shorter than the tolerance. 61 tests; 28 injected bugs each caught. **One-day silver run on YARN (PR #54):** `close_pairs_silver.select_fixes` reads a persisted GS-05 `silver/positions` day in Spark (frozen schema, UTC session, UTC times formatted on the JVM, study box widened by the contact radius, speed filter equal to the reference screen, hard `encounter_silver_max_rows` cap), and `close_pairs_day` runs the day over contiguous windows with brute-force parity on the busiest window. **Whole-day parity (PR #66):** `close_pairs_day.day_parity` checks every contact held in the day's segments against a time-sweep oracle over all selected fixes (no spatial grid, windows or carry), reporting missing, invented and double-counted contacts plus an aggregate (whole-day, not per-window) check of the profile contact counts, and the driver now fails unless both checks pass. After review on #66, both oracles use their own eligibility rule rather than the shared `screen_fixes` (so a screen that silently drops valid fixes fails parity instead of hiding on both sides), and both refuse repeated row keys before comparing. **Ran on YARN for 2024-01-02 from the guarded code** (`application_1788279331828_16555`, code `f52bdd9`, saved status FINISHED/SUCCEEDED, 75.1 s): all 174,026 selected fixes, 20,977,459 pair checks in 27.6 s; oracle, segment and summed per-window contacts all 364,099, with 0 missing, 0 extra, 0 duplicates. Both guards passed on the real day (unique row keys; the independent eligibility kept every fix the shared screen kept). Every other count and the events sha256 equal the first run's. See `docs/gs07_silver_day_parity_yarn_run.json` (verbatim) and `docs/gs07_silver_day_parity_yarn_status.txt`. `scripts/run_gs07_silver_yarn.sh` runs one day and region on YARN, writing an identifier-free receipt and a private events file; 55 more tests (18 Spark, 12 pinning the two committed receipts), 40 injected bugs and 20 receipt/status edits each caught. **Ran on 2024-01-02, NY Bight** (`application_1788279331828_16481`, `master=yarn`, saved status FINISHED/SUCCEEDED, 45.8 s): read all 7,292,731 positions of the GS-05 day (snapshot `99d28685…`, from a PO-made read-only copy), selected 174,026 fixes from 397 vessels, and found 19,168 segments: **494 `candidate`** (≥ 2 h; median 3.4 h, max 21.4 h), 18,211 below the minimum span, 230 `unknown` (missing SOG), 233 still open at day end. Brute-force parity on the busiest 10-min window (1,429 fixes): 3,130 = 3,130 contacts, 0 missing/extra; largest bucket 55. See `docs/gs07_silver_day_yarn_run.json` (verbatim; its `pending_yarn_status` string means "pair with the saved status", which shows SUCCEEDED) and `docs/gs07_silver_day_yarn_status.txt` | One region and day, not full-year or capacity evidence. The region includes New York Harbor and port context is `unknown`, so long slow contacts are likely berthed or anchored vessels; the 494 are proximity candidates for review, not encounters. Every segment touches the core box (measured, not explained). Whole-day parity checks the close-pair search against an exact oracle on this one real day; it is not a measure of detector accuracy. The segment file with MMSIs stays private on the cluster; the search runs on the Spark driver, not distributed. `duplicate_multiplicity` validated but unused. The gap bound is deliberately strict for asynchronous reports. Port context `unknown`: the GS-03 Principal Ports layer is registered but not yet wired into GS-07. Candidates show proximity only, never a transfer. The guarded re-run's YARN status comes from the saved status file; the PO re-queried the first run (#54) live, not this one. Carried forward, outside acceptance: no dev-month run (needs more published GS-05 days), and close-pair candidates are not on the UI map yet (GS-17) |
| Q1 dev month on YARN (GS-06) | February 2024, NY Bight: all 29 days evaluated against a 28-day January baseline on Spark/YARN (`application_1788279331828_15797`, 4 executors; `scripts/q1_month.py`, `docs/q1_month_run.json`, exact spec in `docs/q1_month_spec_2024-02.json`). 57 source days bound by hash inside the job, 425,692,758 rows read, 17,010,876 receipts, 15,808 events, every one in exactly one accounting bucket. In the study region (final February gaps, both endpoints in the core box): **4,593 gaps: 3,474 `supported`, 47 `coverage_drop`, 1,072 `unknown` (23% of the 4,593)**. All 17 report checks pass (status `passed`; without the saved YARN status or the pilot run the report is `incomplete`): the run must be the YARN application in the runner log (a local run fails), a saved YARN status shows SUCCEEDED, and all 94 gaps the one-day pilot counted on 2024-02-05 are reproduced identically (the 78 extra ones there all ended after the pilot's window end) | Application, timings and row counts are runner-reported; source hashes are checkable against NOAA. One region and month; raw-file input, not the lake; no month-long single-node oracle. **Not GS-13 capacity evidence**: an unapproved historical experiment (11.0 G on HDFS at replication 1, author-reported), not to be repeated before a recorded PO authorization. `supported` is not intent. See `docs/q1_coverage_gaps.md` |
| **GS-06 — COMPLETED (this PR)** | All GS-06 acceptance criteria are met: prior-only baseline, distinct peers excluding the focal vessel, endpoint locality, missing source days and `unknown` states are fixture-tested (key rules mutation-checked); global-sort vs partitioned parity holds (chunked oracle, Spark on synthetic and real data, YARN on all 2,640 pilot events); injected-omission controls pass on real traffic (`docs/q1_injected_controls.json`, verdict `passed`). The Q1 lake reader matched the raw-file path exactly on the one published silver day (`docs/q1_silver_real_check_2024-01-02.json`). Issue #7 is closed by `sync_issues.py --apply` after this merges. | **Carried forward as out-of-acceptance:** no Q1 run on a published GS-05 window (none exists yet), one region and one month only, no scaling measurement, thresholds not yet tested against holdout review (GS-10), no full-year run (GS-14) |
| GS-14 December-2023 source prep (T4; January baseline only) | `ingest.download.file_name` accepts only 2023-12-04…2023-12-31 in addition to the 366 days of 2024; `file_url(date)` derives the validated year's NOAA path for the planner/fetch manifest, and GS-05 rejects mismatched source URLs. `year_dates()` still enumerates 2024 only. The official December listing snapshot records 31 advertised files and HEAD metadata for Dec 4 and 31 (`docs/noaa_listing_snapshot_2023_12.json`). Two **bounded 1-MiB compressed prefixes**, not whole files, yielded 34,881 and 36,414 complete rows with the frozen 17-column header; no legacy numeric sentinels occurred in those prefixes (`docs/gs14_dec2023_prefix_probe.json`). | No December full-day validation or 28-day download, January template/run, blanket 2023 import, or full-year release approval. T1 owns `q1_month.py` and must validate its template URLs before I/O. The 2024 evaluation denominator remains 366; GS-14 capacity, owner consent, ACL and retention gates remain. |
| GS-14 completion checker (T1, this PR; task still planned) | `scripts/gs14_completeness.py` decides whether a full-year 2024 Q1 claim can be made from committed GS-06 month runs (`yarn_month` record + `q1_month_spec`). A run counts only if it passed every check, is bound to its exact spec bytes, its snapshot recomputes from the per-day hashes, and it evaluates the whole month against the prior `coverage_baseline_days` (28) days. The baseline length and the config hash every run must carry are read from `configs/config.yaml`, not restated in code (follow-up to #74 review). Across runs: one detector, config and region, and one SHA-256 per source day. `complete` needs each of the 366 days evaluated by exactly one counted run; anything missing, duplicated or rejected gives `incomplete`. December-2023 baseline days and per-month censoring (including year end) are recorded. 17 tests; 21 planted bugs all caught. On the merged February run: **29/366 days, 337 missing, `incomplete`** (`docs/gs14_completeness_2024.json`) | No full-year run exists (GS-10/GS-13 first); no release-wide source manifest yet; not a reconciliation of detector outputs beyond each run's own event accounting |
| GS-14 January baseline input (T1, this PR; task still planned) | `scripts/q1_month.py` builds every day's file entry with the ingest's `file_url` (contract agreed on #15, merged in #98), so January 2024's 28-day baseline, 2023-12-04 to 2023-12-31, comes from NOAA's `csv2023/` folder; Only the two sampled December prefixes (1 MiB each of 2023-12-04 and 2023-12-31, `docs/gs14_dec2023_prefix_probe.json` from #98) are known to match the frozen 17-column header; the other days and the complete files have not been validated. Evaluation stays 2024-only. `prepare` now checks a template before any disk or network work: the month is a literal 2024-MM, the evaluation, baseline and available days are exactly the ones derived from the month and the config, there is one file entry per day, and each name and URL equals the ingest's own; a bad template is refused, never rewritten. Tests: 7 new (14 refused-template cases, none downloading or touching disk; a synthetic January run with a gap that starts 00:30 on 2024-01-01 after a track heard since 2023-12-31), observed failing first; 11 planted bugs: 10 caught, 1 equivalent (the explicit per-day `file_name` call, which the name check repeats) | Uses T4's ingest contract (#98, merged). No December files downloaded and no January run: those wait for the GS-14 storage and access gates (#15). PO decision on #15: every evaluation month needs its own preselected, independently run and reviewed pilot day; February 5 applies only to February, so January stays `incomplete` until it has one |
| GS-14 pilot days preselected (T1, merged #103; task still planned) | PO rule on #15: each evaluation month needs its own preselected, independently run and reviewed one-day pilot. `scripts/gs14_pilot_days.py` fixes them now, before any month run: February keeps its reviewed pilot (2024-02-05); every other month's day is `sha256("gs14-pilot-v1|<seed>|<YYYY-MM>") mod days_in_month`, seed 6513. It reads no AIS data, detector output or run record, writes once, and `--check` recomputes a committed selection. Committed: `docs/gs14_pilot_days_2024.json` (Jan 9, Feb 5, Mar 17, Apr 17, May 9, Jun 28, Jul 16, Aug 6, Sep 2, Oct 24, Nov 14, Dec 19). Tests: 8, observed failing first; 7 planted bugs, all caught | Signed off by the PO on #15 (2026-12-14), file sha256 `4f0041527db5785622bdcfbe64728cf6df16e3d708c74fe285634b6709c5296b`. The sign-off fixes the days only: it authorizes no pilot or month run (GS-14 and GS-13 gates). A day that turns out missing or unusable leaves its month `incomplete`, never substituted; any byte change to the file needs a new sign-off before that month runs. Enforcement is the next row |
| GS-14 pilot-day enforcement (T1, merged #107 and #108; task still planned) | The gate the PO asked for on #103: no month run counts unless its pilot is that month's preselected day. `q1_month report` adds the check `pilot_is_preselected` (the pilot run's day must equal the month's day in `docs/gs14_pilot_days_2024.json`), so a substitute pilot makes the month `failed`. A missing selection file makes it `incomplete` (`pilot_days` in `missing_evidence`); an unreadable, wrong-kind or month-less file makes it `failed`, and `pilot_day_check.preselected_problem` names which (#107 review notes). `gs14_completeness.check_year` now requires the selection (`--pilot-days`, default the committed file) and rejects any month whose recorded `pilot_day_check.day` is not its preselected day, so records written before this check are held to it too; the verdict records the days it checked against. Re-run on the committed February record: still accepted (pilot 2024-02-05), 29/366, `incomplete`; the only change to `docs/gs14_completeness_2024.json` is the new `pilot_days` block. Tests: 6 new, observed failing first; 9 planted bugs, all caught | The days it enforces were signed off on #15 (2026-12-14). No pilot or month run (GS-14 gates). Checks the selection's shape; the seed recomputation is `gs14_pilot_days.py --check` |
| GFW access probe (GS-04) | **Completed** — acceptance run 2026-12-08 03:34 UTC from the merged client (`c8f88d3`, recorded in the committed aggregate summary `docs/gfw_probe_acceptance_summary.json`, hash pinned by a test): status `ok`, exact v5.0 dataset identity on every page for gaps, encounters and vessel identity, bounded fail-closed paging held (8,711 gaps / 3,082 encounters overlapping 2024-01-01, 6 sampled each), 5/5 sampled NOAA MMSIs with dated identity matches. The client pins `:v5.0`, fails closed on inconsistent pages, checks both encounter participants, keeps unknowns visible, and writes timestamped summaries with the client commit; US scope is 8456 + 8453 (Alaska excluded to match NOAA). GFW events are not ground truth. See `docs/gfw_probe.md` | No live encounter-partner lookup yet; NOAA lacks GFW's satellite-reception variables; port visits need a region-filtered walk; a full-window re-run with the fixed client before GS-10; matching is GS-10 |
| Identity/position evidence (GS-08) | **Completed**. Pure-Python reference (`ghost_ships.detectors.identity_evidence`) over the GS-05 silver-positions contract, failing closed on contract violations and on a GS-05 `same_time_conflict` flag it cannot reproduce. Duplicates, same-time conflicts (separation only, never a speed) and positive-dt implied speed are separate paths; speed has a clock-bounded lower bound (`identity_clock_tolerance_seconds`), so one-second jitter is `clock_sensitive`, not an outlier. Greedy speed-consistent tracks separate an `isolated_jump` (bad-fix pattern) from a `persistent_multi_track_candidate` (>= 2 tracks of >= 3 fixes, persistence counted per second: >= 2 switches between single-track seconds or >= 3 co-present seconds, a cross-track pair within 10 min and >= 50 km; a duplicated point inside a conflict second keeps its own duplicate record and multiplicities). `static_identity_report` keeps original names/IMO/call sign/type, counts normalised values and marks every vessel `provider_modified_possible`; churn stays `not_evaluated` while disabled. A multi-track pattern whose whole-run tracks genuinely need fixes from more than one episode is reported as a `split_patterns` record (`censored_by_episode_gap`), never a candidate; load-bearing is judged per pair of tracks, so a pattern complete inside one episode is not flagged as split and does not suppress an unrelated later split; the record binds its `source_snapshot`. Separately, a cross-gap speed edge is reported as `exceeds_review_threshold` or `clock_sensitive` depending on which side of the clock-tolerance margin its speed falls, or not at all if neither; a pattern cut by a window boundary is never flagged either way (pinned by tests). Every record carries a stable `event_id` (detector, version, config hash, snapshot, kind, MMSI, times, row keys); with a declared window, records near its edges are flagged `left_censored`/`right_censored` and edge episodes are counted (the full-day script declares the calendar day). 62 tests. Full-day path `scripts/identity_evidence_full_day.py` (MMSI buckets on disk, 10 parity tests including an instrumented-read regression for the bounded-memory parse; identical to the in-memory path on the real prefix; full-day run not yet made). Bounded probe `python3 scripts/identity_evidence_probe.py --date 2024-01-01 --max-rows 200000` on the first 200,000 rows (00:00-00:47 UTC): 0 duplicate / 0 conflict groups, 37 edges over the review threshold, 0 clock-sensitive, 2 isolated jumps, 6 multi-track records (3 persistent) after the episode bound; the split_patterns figure (1) re-run on 2026-12-13 after the per-pair load-bearing fix. Persistence resets after `identity_episode_max_gap_minutes` (10 min) of silence; inputs need a real source day, one snapshot and one digest per day (shape checks, not archive authenticity). **Persisted-silver reader** (`identity_evidence_silver`) feeds one GS-05 `silver/positions` day straight into the MMSI-partitioned Spark path, keeping every valid-position row of the day (no box/speed filter). **Cluster-verified one-day run:** `scripts/run_gs08_silver_yarn.sh` ran on **YARN** against GS-05's real published 2024-01-02 day (`application_1788279331828_16639`, FINISHED/SUCCEEDED): all **7,292,731** rows, 15,123 MMSIs — 185 duplicate groups, 18 conflict groups, 1,374 speed edges exceeding the review threshold, 34 clock-sensitive, 28 isolated jumps, 132 multi-track records, 10 split_patterns records, 22 persistent candidates. See `docs/gs08_silver_day_yarn_run.json` (identifier-free receipt) and `docs/gs08_silver_day_yarn_status.txt` (independently confirms FINISHED/SUCCEEDED); private per-vessel events stay on the cluster, never committed. 85 tests. See `docs/q3_identity_evidence.md` | One real day run (2024-01-02); no multi-day or full-year run, no GS-13 capacity approval for this path, nothing reviewed by a second pass yet. Provisional, uncalibrated thresholds (see `docs/thresholds.md`). Cross-window state is flags only (no state crosses a window; that is GS-09's scope). No class-sensitive thresholds, no versioned GS-05 event schema (IDs are GS-08-local). Candidates are inconsistencies, not spoofing or cloned hulls; NOAA identity corrections make raw churn unrecoverable |
| GS-09 replay clock/state fixture (merged) | Pure, single-MMSI event-time-ordered replay state emits provisional candidates after a strict idle-time threshold, retracts on short returns, and emits `unknown` rather than false GS-06 finals when coverage is unverified. It rejects out-of-order/same-time conflicting receipts instead of silently dropping them; tests separate source event UTC from replay processing clock | This first-slice module alone does not read files or checkpoint; those are in the driver below. GS-06 peer/baseline classification, canonical IDs, sink-ack latency and deployed replay remain unbuilt. **No final or censored event is publishable**; this slice is merged; GS-09 completed in #85 |
| GS-09 file-source replay driver + checkpoint (merged) | On top of the single-MMSI replay state, `ghost_ships.replay.driver` reads a **persisted silver `heard_at` day** (the frozen 15-column GS-05 contract, validated exactly) and drives one replay state per MMSI in strict source-event-time order. Alerts are bound to the single **verified `source_snapshot`** (mixed snapshots and receipt/verified-source mismatch rejected; restored checkpoints must match the full snapshot/configuration/detector scope; a changed source yields a different scope, so an `alert_id` can never be silently reused across snapshots). Receipts are batched into contiguous event-time windows for checkpointing only: ordered alerts and final per-MMSI state are **invariant to window length** (15 tests, incl. an end-to-end Parquet read). A **durable JSON checkpoint** (atomic write + fsync) restores identical state and resumes without re-emitting or mutating past alerts. Every transition is `provisional`/`unknown`/`retracted` labelled **`pending_gs06`** with `canonical_event_id=None` | **No GS-06 logic**: no coverage peer/baseline classification, no canonical gap/final id, no `final`/`censored` event is emitted — the exact consumed GS-06 surface and its invariants are frozen as a doc contract (`docs/gs09_gs06_integration_contract.md`), not implemented (GS-06 is AleenaBoscoK's lane). Trailing unconfirmed closed gaps stay pending (fail-closed on the lateness watermark); replay arrival is a deterministic offset of source event time, not a sink-ack latency. This slice is merged; GS-09 completed in #85 |
| GS-09 replay on REAL GS-05 output — bounded one-day slice (merged #61) | First run of the driver on **real** published silver `heard_at` (reviewed generation `silver-2024-01-02`, snapshot `99d28685…`), not fixtures. It surfaced and fixed a timestamp-contract bug — GS-05 writes `event_time_utc` as Spark-default `timestamp[ns]` tz-**naive** (INT96), which the driver's exact `timestamp[us, tz=UTC]` check rejected; the validator now accepts any precision with tz `UTC`/`None` (reader stamps UTC), a non-timestamp still rejected, pinned by two regression tests wired into `make test-spark`. On the first event-time hour (**299,993 rows / 11,420 MMSIs**): real same-time-conflict vessels fail closed and are counted (1 MMSI / 53 rows deferred, set aside whole), **11,419 MMSIs / 299,940 rows** replayed → **2,439 transitions (792 `provisional`, 1,647 `unknown`, 0 `final`/`censored`)**; window-length invariance and a mid-run checkpoint save→restore (no re-emit) both held on real rows. Evidence: `scripts/gs09_real_day_replay.py`, `docs/gs09_real_day_replay_run.json` (`passed`). The runner now **validates the claimed time window against the data and fails closed** (no report written) if any receipt falls outside `[--window-start, --window-end)`, and records the observed min/max event time — so the report can never mislabel the input it processed, and the **day/generation provenance is derived from the validated window** (never a hardcoded day; a window spanning two UTC days is rejected) (regression `tests/test_gs09_real_day_replay.py`; raised in review #61 by seshxnk14) | One hour of one day; the 600 s silence cadence is a **replay parameter, not the GS-06 coverage threshold**. No GS-06 classification/canonical id, no same-time-conflict resolution policy, no Spark, no live feed. GS-09 completed in #85 (this real one-day slice merged in #61) |
| **GS-09 — COMPLETED** | End-to-end bounded file replay → GS-06 seam finalization pipeline (`scripts/gs09_file_replay_seam_day.py`). Reads one verified silver `heard_at` Parquet slice, runs `replay_day()`, passes closed-gap alerts through `finalize_replay()`, and records **separate acquisition / processing / finalization stopwatch times** plus seam metrics (`finalized`, `held`, `censored`, `refused`, `by_coverage`). Receipt `docs/gs09_file_replay_seam_run.json` (SHA-256 `8a0813a9…`, pinned in tests): 500 MMSIs from the 2024-01-02 published generation with guaranteed ≥ 12 h coverage; 18,917 clean rows; **3,141 replay transitions** (2,998 `unknown` + 143 `provisional`); **2,998 finalized** / 152 held / 143 censored / 0 refused; `by_coverage: all unknown` (expected: single-day, no baseline). Batch parity ✓, finalization balance ✓, identifier-free ✓, no `final`/`censored` from replay ✓. Issue #10 closed by `sync_issues.py --apply`. | Bounded partial-day subset; not a full-day, full-year, live-feed or Spark run. `coverage_status` is `unknown` for all finalized events (single-day, no baseline). `finalization_seconds` in `Transition` stays `None` by design (file replay). `finalize_window(published=…)` stub not yet populated. GS-17/T2 UI console depends on GS-09 and follows it |
| GS-09 exact eligible-batch parity (merged) | `ghost_ships.replay.driver.batch_alerts` independently recomputes the expected replay alert set directly from each MMSI's event-time sequence — closed candidate gaps (silence strictly over `min_gap`) released once the per-MMSI watermark advances `lateness` past the gap end, plus the trailing open `provisional` when the global timeline extends over `min_gap` past an MMSI's last event. It shares **no code** with the stateful windowed engine, so `batch_alerts == replay_parity_keys(replay_day(...))` cross-checks the state machine against the intended gap semantics (stronger than window-length invariance, which only compares two windowings). 7 tests cover the merged scenario at every window length, a multi-vessel mix, the exact release watermark boundary (±1 s), same-time-conflict/foreign-snapshot fail-closed, the empty day, and a load-bearing check that dropping an eligible vessel breaks parity. All `pending_gs06`; no coverage/finalization | Parity is over the **eligible** (clean, non-conflicting) batch; same-time-conflict MMSIs are deferred, as in the engine. This is a replay-semantics cross-check, not detector accuracy, a full day or a live feed. **Finalization metrics, GS-06 coverage/baseline integration, canonical final IDs and a runnable file-replay entrypoint landed in #85 (see the completed row above); no deployed or Spark replay exists, and replay arrival is still not a sink-acknowledgement latency** |
| GS-09 closed-gap alert identity (T4 follow-up) | For a closed `unknown` without a prior provisional, `replay.state` now mints the existing scope-bound `kind="alert"` `episode_id` from the gap-start observation; when a provisional existed, it reuses that ID. The independent `batch_alerts` oracle and replay tests pin exact parity, future-only stability, snapshot change, and no false final/censored/canonical events. The frozen GS-09↔GS-06 contract now records the PO's ID decision: `finalize_window(alert_ids=…)` maps from this alert ID, while `(source_snapshot, MMSI, window_start, window_end)` is only a verification key. | **GS-09 completed in #85**: GS-08 completed, the GS-06/T1 coverage/finalization seam (#79), finalization metrics (#81) and the end-to-end file-replay entrypoint (#85) landed; no deployed or Spark replay exists, and GS-17/T2's deployed UI console follows GS-09. The new identifier-free aggregate from a local rerun of the retained #61 Jan-2 hour is `docs/gs09_real_day_replay_alert_ids_run.json` (hash pinned in tests): 2,439 transitions, exact independent batch parity and 1,647 valid closed-unknown alert IDs; this is **not** a new cluster read or full day. No full-year or live-feed claim. |
| GS-06 → GS-09 seam adapter (T1, merged #79; uses the T4 alert IDs from #78) | `ghost_ships.detectors.gs06_replay_seam.finalize_replay` turns a file replay's closed `unknown` gaps into GS-06 events, outside `ghost_ships.replay`. Per the PO decision on #71/#15 it requires each closed gap's `alert_id` to be `episode_id(scope, (mmsi,), (gap_start_observation,), kind="alert")`. It checks the gap against the same verified receipts and classifies coverage with GS-06's `decide_coverage` (`unknown` kept where evidence is insufficient). It calls `finalize_window(alert_ids=…)` only for a gap closed in the verified source window, never on replay-clock time; right-censoring uses the verified window end. Every closed gap is accounted for: finalized, or `held` by the replay's lateness rule; one the replay should have released fails closed. 27 tests: exact parity with `coverage_gaps.detect` (all vessels; supported, coverage_drop, sparse, missing baseline day, gap across a missing day), ID mapping, lateness holds and fail-closed cases. 17 planted bugs all caught | The replay now mints the PO-decided closed-gap alert IDs (#78), and the tests feed the adapter the replay's own output, with no stand-in; a closed gap without an `alert_id` is still refused. Each run also returns aggregate finalization metrics (`closed_gaps` = `finalized` + `held`, `by_coverage`, `censored`, `refused`; counts only, no timing; PO decision on #81). First real run in #85 (500-MMSI slice of the 2024-01-02 published day: 2,998 finalized, coverage all `unknown`, no baseline); `finalize_window(published=…)` is not yet populated from existing records. Same-time multi-row endpoints: the replay fails closed, so they are refused here (`detect` marks `endpoint_conflict`). Canonical IDs are `finalize_window` IDs; the oracle's own IDs are kept as `oracle_event_id`/`oracle_alert_id` |
| Review interface | U0 synthetic-fixture review page. **U1 pilot map (GS-12 completed: PR #33, PO decision on #13)**: `scripts/build_ui_snapshot.py` turns a finished GS-06 pilot run into a bounded, manifest-backed snapshot; `dashboard/u1_pilot_map.html` draws gap endpoints only (no route through a gap) over a Natural Earth coastline, with a time brush, four filters plus disposition, and row↔map linking. It refuses runs that do not reconcile with their summary, and any event not shaped exactly as the gap detector emits it (recomputed id, exact `heard_at` evidence refs, no geometry on censored events, two numeric endpoints otherwise, the detector's own limits text). It escapes every displayed value and checks drawn markers against the manifest. The real-data label `PILOT_SAMPLE` requires a verified source chain (raw file bytes → ingest manifest → run source hashes → recomputed source snapshot → the committed `docs/q1_pilot_summary.json` as trust anchor, checked by path and by a reviewed content digest) **and** a `events.jsonl` whose SHA-256 equals the pinned digest of the reviewed pilot run (a replay is byte-identical). Any other run, including an edited event, a locally edited anchor or a caller-supplied `--expected-summary`, is labelled `UNVERIFIED_RUN` under a red banner. The digests live in reviewed code (`ghost_ships.ui.snapshot.PILOT_ANCHOR`), so a new pilot run stays unverified until its digests are reviewed in. On the 2024-02-05 NY Bight pilot: 217 evaluation-day events, 119 markers, 98 censored listed without a position | U1 covers one day, one region and the gap detector only; multi-day / dev-month views are GS-17 scope. No close-pair (GS-07) events in U1; they are on the separate GS-17 close-pair map (next row). U2–U4 reviewer/replay views not built |
| GS-17 close-pair map with gap layer (U2 slice, in progress, this PR) | GS-17 is `in_progress` for this slice (PO decisions on #18). `dashboard/u2_close_pairs.html` has two separate layers, one drawn at a time and each under its own banner naming its day and provenance: **close pairs, 2024-01-02** (GS-07) and **gaps, 2024-02-05** (the reviewed GS-06 pilot day that U1 uses; PO option (b), since 2024-01-02 has no four-week baseline). Close pairs: each marker is the pair's two **observed** fixes at closest approach (no line or route); the panel plots separation at each observed contact (dots only); all four statuses are loaded and counted, `candidate` is the default; banner says proximity only, candidates for review, not findings or confirmed encounters, port context unknown. Gaps: built by the unchanged U1 builder (same evidence contract and `PILOT_ANCHOR` digest check), every loaded disposition including `unknown` with its reason and censored gaps listed without a position. At most `ui_max_events` (500) markers per page, with paging. `scripts/gs07_display_extract.py` (Spark) re-derives the reviewed day and refuses to write unless the segments still match the reviewed `events.jsonl` digest (`4f661a14…`), then writes a private display file (MMSIs) and an identifier-free display receipt. `scripts/build_close_pair_snapshot.py` checks the display file against both receipts and labels the close-pair layer `PILOT_SAMPLE` only when both receipts are the committed, digest-pinned files; The gap layer defaults to the run whose events match U1's reviewed `PILOT_ANCHOR` (the 2024-02-05 pilot); if none does, the newest run is used with a warning and its layer is `UNVERIFIED_RUN`. Tests: pure-Python builder/page checks, headless-browser checks (default view, layer switching, paging cap, escaping) and Spark extract checks. Mutation check: 34 deliberate mutations, re-run against the final code: 31 caught, 3 survivors judged not to be defects (an unbounded "next page", unreachable because the button is disabled on the last page; a page-side close-pair filter the builder already guarantees; a wording change in the not-loaded note). **Ran on YARN for 2024-01-02** (`application_1788279331828_16667`, code `54cfde2`, saved status FINISHED/SUCCEEDED, 52.9 s): the re-derived segments matched the reviewed events digest `4f661a14…`; 19,168 display records (494 `candidate`, 18,211 `below_min_span`, 230 `unknown`, 233 `open`) and 364,099 separation points, equal to the whole-day parity total; display file sha256 `bbe589ee…` (private). Receipt and status committed verbatim (`docs/gs07_display_extract_yarn_run.json`, `docs/gs07_display_extract_yarn_status.txt`) and pinned in `ANCHOR`. Built locally, both layers are `PILOT_SAMPLE`; on that verified build, headless Chrome drew 494 candidate markers (cap 500; all statuses page as 39 pages) and, on the gap layer, 217 rows and 119 markers, as in U1. | The two layers are different days and are never drawn together. Not U2 acceptance: no two-reviewer labelling, no label export with sampling weights (GS-10), no dev-month output. The snapshot and display file hold MMSIs and stay git-ignored. Long slow contacts in this region are likely berthed or anchored vessels (port context unknown) |
| GS-07 review units for GS-10 (GS-17/T2, this PR) | Rules agreed on #11 with T1/T5: `close_pairs_review.build_frame` takes GS-10's own `validation.development` GS-07 inventory (so the segment file is checked against the reviewed receipt and members keep GS-10's `gs07-artifact:` refs) and emits units with exactly the fields `validation.manifest.prepare` accepts. One unordered pair's segments join while each next starts within `validation.review_unit_gap_minutes` (60, new shared config key, PO approval needed) of the run's latest end; flagged = any `candidate`, stratified `all_candidate`/`mixed` × longest candidate span (2–4/4–8/8–24 h) × cluster degree (1/2–3/4+ candidate partners); N1 (`unflagged:n1_fragmented`) = all-`below_min_span` units whose grouped extent reaches `encounter_min_hours`; abstentions, censored-only, short proximity and slice-straddling units are excluded and counted. `scripts/gs07_review_frame.py` writes the frame once, owner-only, plus an identifier-free summary. **Reviewed 2024-01-02 day:** 19,168 segments → 4,556 units; 795 in the frame: 410 flagged (211 all-candidate, 199 mixed; 356 at degree 4+) and 385 N1; excluded 3,473 short proximity, 195 containing an abstention, 55 censored, 38 abstention-only (`docs/gs07_review_frame_2024-01-02.json`). The counts first posted on #11 came from an ad-hoc script that measured the gap from the last-sorted segment's end and are corrected on #11 (e.g. 4,573 → 4,556 units, 411 → 410 flagged). Tests: 22, observed failing first; 17 mutations: 16 caught, 1 equivalent (an `O_EXCL` write behind an existence check) | One development day, not a frozen GS-10 design: no calibration/holdout windows, rubric or reviewers are set, and nothing is labelled. N2 (threshold near-misses) needs a detector re-run on the fix packet and is not built. The frame holds MMSIs and stays private; GS-06 units are T1's (#11) |
| GS-06 review units for GS-10 (T1, this PR) | Rules agreed on #11 with T2/T5; twin of the GS-07 units. `coverage_gaps_review.build_frame` takes GS-10's own `validation.development` GS-06 inventory (the event file is checked against `docs/q1_month_run.json`), keeps the month report's `counted` gaps (final, both endpoints in the core box), joins one vessel's gaps that start ≤ `review_unit_gap_minutes` (60) after the previous one ends, and writes manifest-ready units: flagged = any `supported` member (`all_supported`/`mixed` × `stationary`/`moving` by `review_stationary_max_km` 0.1 × duration band), U1 = all `coverage_drop`. Censored, position-less and outside-core events, abstentions and units outside the slices are counted, never negatives. February: 2,691 flagged and 17 U1 units in the frame from 3,350 February units (`docs/gs06_review_frame_2024-02.json`, identifier-free). 19 tests; 11 of 12 planted bugs caught (the 12th is an unreachable accounting guard) | Development description only: no frozen calibration/holdout windows, rubric, reviewers or labels (GS-10). U2 (30–60 min sub-threshold silences) needs a re-run of gap extraction. `review_stationary_max_km` (0.1 km) approved by the PO on #97 |
| GS-06 sub-threshold controls (U2) for GS-10 (T1, this PR) | PO item 7 on #11; strata declared on #11 before any counting. `coverage_gaps_review.build_subthreshold_frame` takes a GS-06 run whose only config change is `dark_gap_min_minutes: 30` and keeps silences of 30 to under 60 min with the frame's eligibility (`final`, both endpoints in the core box, in a slice). One vessel's eligible sub-threshold silences and all its silences of 60 min or more (and censored ones) are grouped by `review_unit_gap_minutes`; a unit holding any of the latter is excluded (`touches_60min_gap`), so no vessel-time is reviewed twice. Strata (4): `unflagged:subthreshold|{stationary|moving}|{dur_30-45m|dur_45-60m}`. `scripts/gs06_review_frame.py --subthreshold` refuses a record whose `config_hash` is not the shared config's with only that key at 30 (`103f1a7a9ad134a5`); the shared 60-min default and its hash `00172a02a29e41bf` are unchanged. Tests: 11, observed failing first; 15 planted bugs, all caught | No real counts yet: counting February needs a 30-min re-run of the month on the cluster, which waits on its own release. Calibration slice only; no holdout input |
| U2 labelling workspace (GS-17, this PR) | Format and PO decisions on #11 (T5 aligned). `dashboard/u2_review.html`: a reviewer picks their name, then labels each unit of a review set (`pattern_supported` / `pattern_not_supported` / `insufficient_evidence`, at least one protocol reason code, optional note; keys 1/2/3, n/p) and exports a write-once vote file (`gs17-u2-votes-v1`) bound to the review fingerprint and the SHA-256 of the evidence bundle and page. Blinded: the bundle carries no stratum, flagged or detector status, evidence label or cluster degree, and units are in hash order. `scripts/u2_review.py`: `draw` (calibration set from a development frame, own seed; never holdout), `bundle` (events checked against the reviewed receipt through GS-10's inventory), `merge` (fails closed on any mismatch, then GS-10's `resolve` with reason = sorted codes + note, `agreement_rate`, `weighted`; disagreements stay unresolved until a non-reviewer adjudicates). A GS-10 holdout manifest is accepted only if `manifest.read` reproduces it, it has a draw, and its fingerprint is in `docs/gs10_approved_manifests.json` (PO-signed; empty). **Real calibration round built from the 2024-01-02 frame** with the example protocol `docs/u2_calibration_protocol.example.json`: 50 units (30 flagged over 10 strata, 20 N1), 466 segments; in headless Chrome one reviewer labelled all 50 by keyboard and exported 50 votes. Proportional allocation left 8 small flagged strata (14 units) undrawn. Tests: 25, observed failing first, incl. a browser run whose exported file the merge accepts; 31 mutations: 26 caught, 5 equivalent (each caught by a later check, named in the progress doc) | Not U2 acceptance: no real reviewers have labelled, and GS-10's rubric, reason codes and reviewers are not frozen (the protocol file is an example). Calibration labels are never evaluation results. Bundles and vote files hold MMSIs and positions and stay private |
| U4 bounded demo build (GS-17, this PR) | PO decision for today's presentation: U4 may be bounded to the days that have run rather than a full year. **Local-only** (PO review on #105): the page is served from a checkout with `make ui` and is not part of the public presentation build, which still publishes only its own five-file allowlist. **Receipt accounting is checked before anything is shown** (PO review): e.g. Q1 counted gaps = sum of coverage classes = per-day totals and event buckets = total; GS-07 segments = by-status = by-evidence sums with zero-difference whole-day parity; GS-09 by-coverage = finalized, finalized + held = closed gaps, transitions = by-status sum; GS-14 evaluated + missing = expected; GFW fetched ≤ reported; injected controls passed ≤ cases; no negative counts; every displayed share within [0, 1]. The calibration summary has a **strict schema** (exact field allowlist, sha256 and handle formats, label and stratum-kind allowlists, label counts = units, unresolved and status consistent); only allowlisted fields reach the page. `calibration_summary` refuses an empty merge, an agreement rate that is not recomputed from the units, and an unresolved list that does not match the unlabelled units, and records `merged_sha256` of the private merged file, which is preserved so the summary can be re-derived. `dashboard/u4_demo.html` has five per-question views (Q1 gaps, Q2 close pairs, Q3 identity evidence, Q4 replay, Q5 trust and scale), a GFW panel with its recorded blocker, and a one-click tour (`#q1`…`#gfw` open a view directly). `scripts/build_u4_demo.py` (`ghost_ships.ui.demo_u4`) reads **every** displayed value from a named JSON path in a committed, identifier-free receipt under `docs/`, and records the receipt file, its sha256 and the path (ratios record numerator and denominator paths); the page shows that source under each number and types no numbers of its own. The build refuses a missing path, a non-scalar, an identifier-like nine-digit string, a fraction outside [0, 1] or a zero denominator. Each view carries its own provenance banner (Q1 `DEV MONTH (2024-02, 29 evaluation days)`, Q2–Q4 single days of 2024-01-02, Q5 `BOUNDED`), its limits text, and an uncertainty/abstention block (e.g. Q1: 32.6% of counted + censored gaps are abstained or censored; Q4: 100% of finalized replay events have coverage unknown). Q5 shows the **first real two-reviewer U2 round** (GS-07 calibration set `5adb5ec5…`, 50 units, reviewers `seshxnk14` and `vidnyu` labelling independently in `u2_review.html`, merged by `scripts/u2_review.py merge`): label agreement **0.98** (49/50); flagged units 30 `pattern_supported`; unflagged N1 units 17 `pattern_supported`, 2 `insufficient_evidence`, **1 unresolved** awaiting a non-reviewer adjudicator, so GS-10's weighted estimate is not computed yet. `build_u4_demo.py --calibration-merged <private merge> --calibration-record <draw>` writes `docs/u2_calibration_gs07_summary.json`, counts only (no unit refs, votes or MMSIs; the builder refuses refs). Tests: 28 in `tests/test_u4_demo.py`, observed failing first; 39 planted bugs: 37 caught, 2 equivalent (a zero-units check implied by positive label counts; an allowlisted copy implied by the exact-field check) | **Not a full year**: GS-14 records 29 of 366 days evaluated, and the page says so. No holdout estimate and no GFW agreement exist (GS-10 is planned); the GFW panel shows what the GS-04 probe recorded and credits Global Fishing Watch. Q4 delays are per run, and the file replay emits no eviction transition. Calibration labels are on the development frame and check the rubric and reviewers, not detector accuracy; 17 of 20 N1 units looking side by side is a calibration observation about the minimum-span threshold, not a measured miss rate. Links to the U1/U2 pages need their private local data. Not the full U4 acceptance |
| Local quality checks | Pure-Python tests, document contracts and GitHub Actions | These do not establish detector accuracy or full-pipeline correctness |

One AIS detector has run on the cluster: GS-06 Q1 on Spark/YARN from raw HDFS files, first as the
one-day pilot (identical to the oracle), then for the February 2024 dev month in one region (29
evaluation days, 17 report checks pass, the pilot day reproduced; runner-reported execution, raw-file
input rather than the lake, not GS-13 capacity evidence). GS-07 close pairs have run once on YARN for one day and region from the GS-05 silver positions
(`docs/gs07_silver_day_yarn_run.json`; the search runs on the driver after a Spark selection). The GS-06 coverage grid (a reference
primitive, not a detector) has run as Hadoop MapReduce on YARN for one day. The bounded single-node Q1 pilot is
reported above; Spark/lake-backed coverage-qualified gaps, multi-day/distributed close-pair analysis, identity
evidence (a single-node reference, a local-mode Spark path with fixture parity, a persisted one-day silver reader and bounded prefix probes exist; no YARN run), streaming replay, GFW matching, evaluation and full-year publication remain
implementation work. **The original November 22 lake and
November 25 detector gates were missed; the November 29 deployed-demo deadline has not
moved.** No unapproved reduced scope or annual result is claimed. See the
[execution board](docs/execution_board.md) and [measured progress](docs/implementation_progress.md).

### Report drafts

Early T3 drafts of report sections live in [`docs/report/`](docs/report/):
[`q3_identities.md`](docs/report/q3_identities.md) (methods 4.3 and results 5.3 for Q3) and
[`q5_gfw_and_validation.md`](docs/report/q5_gfw_and_validation.md) (T3 parts of 5.5 GFW access
and comparability, and of section 7 threats to validity). They follow the skeleton in
`docs/course_alignment.md` §5, cite only recorded artifacts, and mark every result not yet run.
**Cluster-verified full-day run now reported.** `q3_identities.md` §5.3 replaces its "only a bounded prefix probe exists" status with the real one-day GS-08 run on Spark/YARN against GS-05's published 2024-01-02 silver day (`application_1788279331828_16639`, FINISHED/SUCCEEDED): 7,292,731 positions, 15,123 MMSIs — 185 duplicate groups, 18 conflict groups, 1,374 speed edges over the review threshold, 28 isolated jumps, 132 multi-track records (22 persistent candidates), 10 split_patterns records. The earlier 200,000-row prefix probe is kept only as a superseded before/after sanity check, not the reported result. A one-hour dev-window slice of this run was also shared with T5 for GS-10/GS-11 protocol development (`docs/gs08_dev_window_share.md`). Dev-month and year-wide Q3 results remain unrun, pending GS-10's frozen evaluation protocol and GS-14's full-year execution. GS-15 (holdout evaluation, demo and report assembly) has **not** started and stays `planned`.

The T1 draft [`q1_gaps.md`](docs/report/q1_gaps.md) covers the reference-layers part of section 2
(GS-03), the Q1 method 4.1, Q1 results 5.1 (pilot day, injected-omission controls, the February
2024 dev month with every event accounted for and a day-bootstrap interval on each class share,
and the lake reader's check on the one published silver day) and the GS-14 part of section 6, which
records that the full year has **not** run. Every figure is taken from a merged record
(`docs/q1_month_run.json`, `q1_injected_controls.json`, `q1_pilot_summary.json`,
`reference_layers.json`, `q1_silver_real_check_2024-01-02.json`).

## Architecture and technology choices

Target pipeline—not a claim that each stage already runs:

```text
NOAA daily .csv.zst
  → bounded ingestion + integrity/schema checks
  → bronze Parquet: typed source evidence + explicit QC dispositions
  → silver: tracks + heard_at receipts + peer-support context
  → Spark candidate detectors
  → versioned gold evidence → review UI + report
                         ↘ historical replay with Structured Streaming
```

| Tool | Intended role | Execution status |
|---|---|---|
| Spark DataFrames / SQL / windows | Cleaning, joins, gaps, position evidence and candidate extraction | **Packaged execution verified** (worker `mapPartitions` imports and path checks); GS-06 Q1 detector in PySpark with exact parity tests; **one pilot run on YARN from raw HDFS files, identical to the oracle** (`docs/q1_spark_yarn_run.json`), then **the February 2024 dev month on YARN** (one region, raw-file input, runner-reported execution; `docs/q1_month_run.json`) |
| HDFS + Parquet | Distributed typed lake | **Layer/checkpoint URIs verified**; Jan-2 typed bronze uploaded and both silver tables written/read back on YARN (app `_16250`). No selected HDFS snapshot/recovery or full-year lake |
| Hadoop MapReduce | Focused distinct-peer aggregation with Spark parity | **Two-job Hadoop Streaming coverage grid implemented** (`jobs/coverage_grid/`: dedup (cell, bin, MMSI), then count; combiners; Hadoop counters); identical to Spark `countDistinct` and the oracle on fixtures, random data and the real 2024-02-05 day (7.8M rows, 217,707 cell-bins, 0 differences; `docs/coverage_grid_parity.json`) through a local Hadoop-contract runner, and **run on NYU Dataproc YARN** (applications `_14150`/`_14154`): the cluster grid is identical cell for cell, 217,707 cell-bins; every entry point (both run scripts and the local runner) refuses a day with multi-line CSV records, and cells use exact decimal edges (`docs/coverage_grid_yarn_runs.json`) |
| Dask DataFrame | Bounded profiling/aggregation comparator | Recommended course-aligned demo; not installed/pinned/tested for this project |
| DuckDB | Serious single-machine SQL benchmark | Planned; not installed/pinned/tested for this project |
| Spark Structured Streaming | Historical replay, late data and checkpointed state | Planned; no live-feed claim |
| Python + zstd + manifests + CI | Pilot profiling, integrity checks and reproducibility | **Hardened pilot completed** (bounds-checked budgets, decoded integrity, per-file locks, manifest consistency, exhaustive parse stats; `make test` runs the current repository contracts). |

Kafka/Avro and MongoDB are optional unless a project-specific requirement or demonstrated
need justifies them. Vector search is deferred. We do not add tools merely to increase a
technology count. See the [class-objective mapping](docs/technology_alignment.md).

## Run local checks and the U0/U1 interfaces

### Bounded demo (U4, GS-17)

```bash
python3 scripts/build_u4_demo.py   # reads committed receipts only; writes dashboard/data/u4_demo.json
make ui                            # then open http://127.0.0.1:8000/u4_demo.html (#q1 … #gfw)
```

Every number on the page names its receipt and JSON path. It is a bounded build (one month and single days), not a full year.

### Public presentation preview (Render-ready, not the full demo)

This branch adds a **static, synthetic-only presentation site** at `presentation-site/`.
It reads the committed, identifier-free GS-14/GS-05/GS-09 receipts at build time for
bounded progress (29/366 evaluation days, one published silver day and a partial-day
file replay), and transforms the existing hand-written U0 fixture into pseudonymous
examples. These examples are not results from the measured runs. The build copies
only three reviewed frontend files and two curated JSON outputs: it does **not**
publish `dashboard/data/`, source archives, HDFS assets or actual MMSIs.

```bash
python3 scripts/build_presentation_site.py
python3 -m http.server 8000 --bind 127.0.0.1 --directory presentation-dist
# open http://127.0.0.1:8000/ in a browser
```

For Render: connect this **private** GitHub repository to a Render account and
create a **Static Site** from `main` after this PR is reviewed and merged.
Use `python3 scripts/build_presentation_site.py` as the build command and
`presentation-dist` as the publish directory (or import `render.yaml`). The
site itself is **public**: never set the publish directory to the repo root or
`dashboard/`. No Render account or live site is configured by this PR. This
preview does not deploy Spark/HDFS, show real per-vessel exports, or satisfy
the full-year/demo acceptance gate; GS-17 U3 remains a separate draft PR.

From the repository root, with Python 3 and Git available:

```bash
make test
make ui
```

`make test` runs the stdlib test suite without installing Spark or connecting to NYU.
For local Spark work (Java 11 or 17 and Python 3.8-3.11; NYU uses Java 11 / Python 3.11): `make setup-dev` installs hash-locked
`requirements-dev.lock` (PySpark 3.5.3 / Py4J 0.10.9.7, the NYU versions) into `.venv`, and
`make test-spark` runs the GS-06 oracle-vs-Spark parity tests (also a separate CI job).
`make ui` serves the synthetic review page at `http://localhost:8000/u0_review.html`;
stop it with Ctrl+C. Its examples are synthetic, not measured vessel findings.

The U1 pilot map at `http://localhost:8000/u1_pilot_map.html` needs a locally built snapshot
(about 0.92 GiB of source downloads; the snapshot holds MMSIs and is git-ignored):

```bash
python3 scripts/ingest.py --fetch 2024-01-08 2024-01-15 2024-01-22 2024-01-29 2024-02-05 --budget-gib 1.5
python3 scripts/fetch_reference.py --fetch coastline   # optional basemap
python3 scripts/q1_pilot_run.py                        # GS-06 pilot, a few minutes
python3 scripts/build_ui_snapshot.py                   # -> dashboard/data/u1_snapshot.json
make ui
```

Without a snapshot the page shows a red "NO SNAPSHOT LOADED" banner and no data. `make ui` binds to
`127.0.0.1` only, so the identifier-bearing snapshot is not served to other machines.

Locked core dependency: `make setup` creates `.venv` from hash-pinned `requirements-core.lock`
(PyYAML 6.0.3). Selected extras remain in `requirements-optional.in`. Do not install another
PySpark over the cluster runtime; the dev lock is for laptops and CI only.

## Run the bounded ingestion pilot

Network access and sufficient local disk are required. Python handles downloads and
integrated `zstd` decode/validation (zstd CLI required).

```bash
python3 scripts/ingest.py --plan 2024-01-01 2024-01-02 2024-01-03
python3 scripts/ingest.py --fetch 2024-01-01 2024-01-02 2024-01-03 --budget-gib 1
python3 scripts/verify_pilot.py --raw-dir data/raw --output-dir /tmp/gs02-final --budget-gib 1 --dates 2024-01-01 2024-01-02 2024-01-03
python3 scripts/ingest.py --reconcile 2024-01-01 2024-01-02 2024-01-03
```

Completed pilot: 21,873,664 rows, 594,421,628 bytes, contiguous, fully validated (decoder rc 0,
headers frozen, outside-date 0, format-invalid 0). `verify_pilot.py` re-validates current disk,
conserves receipt/position/QC counts and writes summary to `/tmp`. `reconcile` now re-checks latest
manifest + current disk hash/size/decode per requested date. Downloads use conditional `If-Match`
whole-file GETs, per-file locks and no-clobber `link` publication; Range resume is explicitly not
supported. Raw files and manifests stay out of Git; annual download remains gated. See
`docs/pilot_verification.json` and `docs/runtime_verification.json`.

`make sample` (`--sample`) remains a fail-closed stub; `make batch-month`/`stream` and `dashboard/app.py` remain intentional fail-fast entrypoints until GS-05/09. `make explore` opens analysis placeholders, not completed analyses.
`docs/archive/docker-compose.unverified.yml` is the archived unverified design example, not a supported runtime quickstart.

## Run the GFW access probe (GS-04)

Requires your own GFW API token in the process environment (never commit it or `.env`),
network access, and the NOAA pilot file for **every day** of the window in `data/raw/`
(`ais-YYYY-MM-DD.csv.zst`) for the MMSI checks; with a day missing, the run reports `partial`
whenever there are US-tagged events to check.

```bash
export GFW_TOKEN=...
python3 scripts/probe_gfw.py --start 2024-01-01 --end 2024-01-04
python3 scripts/probe_gfw.py --tiny     # small acceptance run: 1 day, 2 events/page, ≤ 3 pages
```

The client always sends a custom `User-Agent` (Cloudflare refuses default client signatures).
Each run writes aggregate counts to a new timestamped `data/gfw_probe/summary[_tiny]_<UTC stamp>.json`
(never overwritten, with the client commit) and caches raw responses beside it;
`data/gfw_probe/` is gitignored. Status is `ok` only when every requested check fully ran;
otherwise `partial`/`error` (exit 1). A missing token or refused access exits 2 and is
recorded as BLOCKED, never as zero events. GFW events are algorithm output, not ground truth.
Dataset identifiers are pinned to `validation.gfw_dataset_version` (`v5.0`); a page reporting
another dataset or version, or none, is an error for that dataset. Results, withdrawn claims and comparability: `docs/gfw_probe.md`.

## NYU Dataproc access

Measured runtime: **Spark 3.5.3 · Hadoop 3.3.6 · Scala 2.12.18 · Python 3.11.2 · Java 11.0.30**.
The local ignored `.env.dataproc` holds connection metadata only. New collaborators should
create their own local file using the documented project/zone/VM and their NYU account.

```bash
source .env.dataproc
gcloud compute ssh "$DATAPROC_VM" \
  --project="$GCP_PROJECT" --zone="$GCP_ZONE" --account="$GCP_ACCOUNT"
```

Authenticate using your own NYU Google account with `gcloud auth login`. Never commit
passwords, OAuth tokens, private SSH keys or service-account keys. Credentials remain in
the Google CLI/SSH stores, not `.env`.

Two independent verifications succeeded: smoke `application_1788279331828_8374` (100 rows, sum 4,950)
and packaged runtime `application_1788279331828_8390` ( imports, URIs, file-stream checkpoint
metadata). Both were capped (1 executor, 1 core, 1g). Evidence includes artifact SHA256s, worker
hosts and package hashes. This proves runtime packaging—not AIS detector correctness.
[Setup](docs/runtime_setup.md) · [Runtime evidence](docs/runtime_verification.json) · [Historical smoke](docs/cluster_verification.json) · [NYU environment](docs/nyu_environment.md)

## Team and contribution workflow

| Person | GitHub | Intended lane |
|---|---|---|
| Shaahid — product owner | @shaahid-ahmed | Integration, scope and assignments |
| Aleena | @AleenaBoscoK | Q1: coverage-qualified gaps |
| Vidyarth | @vidnyu | Q2: close pairs and review UI |
| Vaishnavi | @vrathod07 | Q3: identity/position evidence |
| Seshank | @seshxnk14 | Q5: validation and scale |

Lanes are now **active**: issues are assigned to lane owners (Aleena T1, Vidyarth T2, Vaishnavi T3, Shaahid T4, Seshank T5) with balanced load (2 large each) — see `AGENTS.md` and `scripts/sync_issues.py`.
Read [AGENTS.md](AGENTS.md) and [AGENT_RULES.md](AGENT_RULES.md) before contributing.

1. Work on an issue-linked feature branch; never push directly to `main`.
2. **Every PR must update this README with a relevant, accurate content change**, including
   documentation-only, configuration, test and dependency PRs. No whitespace-only checkbox edits.
3. Keep the plan, agent guidance, task metadata, board and managed issues synchronized in the
   same PR. Run `make test` and `make sync-check`; attach actual acceptance evidence.
4. Obtain one approving review, pass up-to-date required checks and resolve conversations.
   New commits dismiss stale approvals. Administrators are subject to the same protection.
5. Merge through the PR. GitHub automatically deletes eligible merged source branches;
   `main` remains protected. Do not delete unmerged work or disable protection as a workaround.

The required `stdlib-tests` job includes the README-update gate on pull requests. It checks
committed content against the PR merge base; reviewers still verify relevance and accuracy.
For a local check (fetch the target first):

```bash
python3 scripts/check_readme_update.py --base origin/main --head HEAD
```

If viewing an unmerged branch, its README/workflow changes are not yet on `main`.
Do not bypass required approval to activate them. Once merged, the target workflow applies
the README gate to subsequent PRs.

## Course grading and acceptance

| Category | Points |
|---|---:|
| Technique/Execution | 125 |
| Technologies | 125 |
| Report: analysis, presentation, execution | 125 |
| Innovation/Applicability | 40 |
| Source code/code quality | 20 |
| **Total** | **435** |

Team size 5, deployed-demo deliverable, and stack confirmed (GS-00, 2026-11-19); GS-16 confirmed 35% final project weight and Spark/HDFS core with MapReduce/Dask optional (2026-12-14; individual grading and checkpoints not specified by instructor, original Nov 29 target passed). Each technology claim needs real execution evidence; each research question needs an analysis artifact and explicit limitations. Report actual contributions and assistance accurately.

## Documentation and layout

- [PLAN.md](PLAN.md): architecture, scientific contracts, milestones and execution gates.
- [Task board](docs/execution_board.md) / [task source](docs/tasks.json): scope, dependencies and acceptance.
- [Course alignment](docs/course_alignment.md) / [tool mapping](docs/technology_alignment.md): grading evidence.
- [UI ladder](docs/ui_plan.md): U0 synthetic → U1 pilot → U2 review → U3 replay → U4 final demo.
- [Q1 gap semantics](docs/q1_coverage_gaps.md) (GS-06): exact detector rules and decisions for review.
- [Reference layers](docs/reference_layers.md) (GS-03): ports, anchorages, coastline, EEZ; licences and unknown-coverage rule.
- [Data dictionary](docs/data_dictionary.md), [threshold hypotheses](docs/thresholds.md),
  [pilot profile](docs/pilot_profile.json) and [capacity worksheet](docs/capacity_worksheet.md).
- [Review findings](docs/plan_review.md), [source ledger](docs/sources.json) and
  [repository research snapshot](docs/repo_snapshot.json).

`src/ghost_ships/` holds core helpers and explicit unimplemented interfaces; `jobs/` batch/replay
entrypoints; `scripts/` ingestion/setup/verification; `tests/` local safeguards; `configs/` design
tunables; `dashboard/` U0 and future UI; `notebooks/` analysis notes; `data/` the ignored lake.

## GS-10 development controls

`ghost_ships.validation.development` inventories bounded GS-06 event, GS-07
segment, and GS-08 identity-evidence (`--detector gs08`) JSONL from an approved
development run. It verifies the reviewed receipt
digest, preserves all statuses and unknowns, and refuses duplicate references.
Use `--digest-mode gs06-canonical` for the Q1 month/YARN receipt convention;
GS-07 receipts use the default byte digest. GS-07 inventory references are not
canonical event IDs. This is not a review sample, and no real event-level input
is present in this checkout. See [handoff requirements](docs/gs10_handoff.md).

Run `PYTHONPATH=src python3 -m ghost_ships.validation.controls PATH/TO/q1_injected_controls.json`
on the merged GS-06 aggregate report. The adapter retains each scenario's exact
recovery, coverage breakdown, denominator and failures alongside the source snapshot.
Several scenarios reuse the same injected windows. Keep them separate and outside
holdout adjudication. This command reads the upstream results without rerunning GS-06.

## GS-10 review sampling

Prepare a private, reproducible review manifest with
`PYTHONPATH=src python3 -m ghost_ships.validation.manifest REQUEST.json --config configs/config.yaml --out NEW_PRIVATE_PATH.json`.
The command binds the supplied frame, grouped fragments, reviewer/rubric metadata,
allocations and parsed config to hashes. Unset promotion criteria return `blocked`
(exit 1, no returned draw). A complete proposal is only `ready_for_owner_review`,
not an approved freeze. Existing output files are never overwritten. See the
[GS-10 handoff](docs/gs10_handoff.md) for inputs, limitations and remaining decisions.

`ghost_ships.validation.sampling.draw_sample(groups, quotas, seed=...)` accepts
eligible review IDs and planned counts keyed by stratum. Group fragments and
separate calibration from holdout before constructing the frame. Use the configured
sampling seed and retain the frame version, allocations, runtime and returned IDs.
Each stratum reports inclusion probability, inverse weight and any shortfall.
Empty strata have unavailable weights. Synthetic tests cover the draw. By PO
decision on #11, `configs/config.yaml` and `docs/thresholds.md` now record the
predeclared promotion gate (`promotion_min_adjudicable: 40`,
`promotion_max_interval_width: 0.30`, applied separately per detector's flagged
and unflagged 50-case holdout draws) and the frozen UTC time split (calibration
`2024-01-01` to `2024-03-01`, untouched holdout `2024-03-01` to `2025-01-01`,
`unseen_vessels: true`, `sampling_seed: 2024`). `ghost_ships.validation.evaluate`
and `scripts/gs10_evaluate.py` add floor-1 stratum allocation and fail-closed
per-draw (`flagged:*` / `unflagged:*`) promotion-gate evaluation over resolved
`gs17-u2-merge-v1` outputs. GS-10 remains open until eligible Mar–Dec holdout
frames exist, the team approves each holdout manifest fingerprint in
`docs/gs10_approved_manifests.json` via a reviewed PR (PO delegation on #11),
and holdout labelling completes.

Before opening labels, use `ghost_ships.validation.protocol.split` on
(unit ID, fragment group, MMSIs, assigned slice) records. Define calibration
and holdout time/region windows upstream. Use unseen=True for cross-vessel claims.
Retain a private versioned record of windows, assignments, snapshot/config hashes,
detector versions, rubric, reason codes, seed, draws, confidence and promotion
criteria. Save its `fingerprint` alongside the record. Changes after review
require a new version and untouched evaluation slice.

Use `resolve` with two reviewer IDs mapped to (label, reason). Preserve pending
conflicts until explicit adjudication. Report `agreement_rate` before resolution.
For each detector and flagged/unflagged frame separately, pass complete
(population size, adjudicated labels) strata to `weighted`. It expands counts by
inverse selection probability and uses simultaneous conservative Hoeffding
bounds for supported and unsupported proportions under uniform sampling without
replacement in each stratum. Census strata contribute exact totals. Report
unknown fractions and worst/best bounds alongside the interval. Unflagged review
is a miss audit. The `gate` checks evidence sufficiency using the two configured
promotion criteria (`40` adjudicable cases and `0.30` max 95% interval width, set
by PO decision on #11); holdout itself remains unopened until Mar–Dec frames exist
and each manifest fingerprint is approved in `docs/gs10_approved_manifests.json`.

For a single unweighted sample, `ghost_ships.validation.review.summarize` reports Wilson
intervals among adjudicable cases and bounds across all unknown outcomes.
Stratified estimates still require design-aware analysis. Reviewers independently
record a reason and one of `pattern_supported`, `pattern_not_supported` or
`insufficient_evidence` while blinded to rank and external matches. Preserve both
labels and resolve disagreements explicitly before summarizing.

`ghost_ships.validation.gfw.agreement` compares bounded, already comparable
project and Global Fishing Watch frames. Supply the configured time and distance
tolerances and normalized records with id, kind (gap or encounter), participants
(MMSIs), start/end (epoch seconds), lat/lon and identity_valid. Set the latter
true only after checking dated mappings for every participant. The matcher
maximizes one-to-one matches and reports both eligible denominators. Its fixture
tests establish algorithm behavior only. Real comparison awaits the full-window
handoff, eligibility audit and detector outputs.


## GS-11 bounded benchmark checks

The actual GS-06 detector can now run through `ghost_ships.benchmark.q1` using
its Python reference or a capped local Spark session. Every repetition checks
complete materialized events, including unknown/censored evidence, against the
reference. Input/scope/config/output hashes and separate startup/setup/oracle
costs are recorded. This is bounded warm computation, not a DuckDB detector
comparison or a real-data scaling result.

The GS-07 close-pairs detector (`close_pairs.extract_window`) can also run
through `ghost_ships.benchmark.q2` (Python-only, `cores=1`), checking
self-consistency across repetitions (`self_consistency_parity`, with
`independent_oracle=false` since no distributed Spark contact-search
implementation exists). See [usage and handoff limits](docs/gs11_handoff.md).

The GS-08 identity-evidence detector (`identity_evidence.check_identity_evidence`)
can also run through `ghost_ships.benchmark.q3` (Python-only, `cores=1`),
checking self-consistency across repetitions (`self_consistency_parity`, with
`independent_oracle=false`). See [usage and handoff limits](docs/gs11_handoff.md).


Pass a callable returning fresh event IDs and an independent reference iterable
to `ghost_ships.benchmark.run.measure(workload, expected_ids, repetitions=3)`.
Each run collects all IDs in memory inside the timer, then checks exact IDs and
multiplicities. A failed run raises. Record the failure with its workload and limits.
The helper separates one warmup and reports individual timings, median and range.
Use at least three timed runs for the study. Record cold startup and I/O separately.

Use the same arguments with `report(..., metadata=...)` to retain failures and
driver CPU time. Supply workload, snapshot, engine version and caps in metadata.
Check status before comparing runs. Inspect error text for secrets before sharing.
Peak RSS covers the driver process lifetime (bytes on macOS, KiB on Linux).
Collect executor, spill and shuffle metrics separately.

### Validate paired engine reports

After saving fresh DuckDB and Spark fixture JSON reports, run
`PYTHONPATH=src python -m ghost_ships.benchmark.comparison DUCKDB.json SPARK.json`.
Mismatched inputs, budgets, workloads, queries, outputs, counts or repetitions
block comparison (exit 1, no ratios). Timing samples must be finite and their
medians/ranges must reproduce. Success is `synthetic_comparison_only`, never a
real detector speedup or scaling result. See the [GS-11 handoff](docs/gs11_handoff.md)
for interpretation limits and remaining real-workload requirements.

### GS-05 Parquet read parity

Use the optional benchmark environment and additionally install PyArrow from
the upstream GS-05 requirements-parquet.lock. With the Java and Spark settings
below, generate a new temporary fixture from the producer schema and compare it:

```bash
PYTHONPATH="$GS05_CHECKOUT/src" python tests/build_gs11_parquet_fixture.py "$NEW_FIXTURE"
PYTHONPATH=src python -m ghost_ships.benchmark.parquet "$NEW_FIXTURE"
GS11_TEST_PARQUET="$NEW_FIXTURE" make test
```

The generator requires a fresh file path. Three synthetic rows exercise nullable
values, UTC microseconds, list fields and an identifier with leading zeros. The
comparison collects every column of every row from each engine, checks exact
multiset equality against Arrow and emits counts and hashes. Use bounded inputs.

### Reproduce the synthetic SQL comparison

On Apple Silicon use a separate Python 3.11 environment with
`pip install --require-hashes -r requirements-benchmark.lock`. The optional lock
adds DuckDB for local SQL and an isolated Java runtime for the pinned local Spark.
Keep this environment off the NYU cluster.

```bash
export JAVA_HOME="$(python -c 'import jdk4py; print(jdk4py.JAVA_HOME)')"
export PYSPARK_PYTHON="$(command -v python)"
export SPARK_LOCAL_IP=127.0.0.1
PYTHONPATH=src python -m ghost_ships.benchmark.fixture duckdb --cores 1 --memory-mb 1024 --repetitions 3
PYTHONPATH=src python -m ghost_ships.benchmark.fixture spark --cores 1 --memory-mb 1024 --repetitions 3
```

Capture stdout in a fresh private JSON file per invocation. Require zero exit
and matching input, SQL and output hashes. Each engine checks exact rows against
hand-derived answers for distinct coverage, successive intervals and same-cell
pairs. Startup, view setup, first execution, warmup and repeated executions have
separate timings. Later queries share the process. Disk caches are uncontrolled.
The memory settings govern DuckDB-managed memory and Spark driver heap respectively.
Whole-process caps require external enforcement. Four synthetic rows exercise
the adapters only. Detector parity, real input I/O, cluster metrics and measured
scaling remain pending.
