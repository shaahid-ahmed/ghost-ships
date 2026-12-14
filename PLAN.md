# Ghost Ships — reviewed execution plan

Repository governance: `main` has GitHub-enforced PR/review/CI protection including admins;
force pushes and deletion are disabled. Verified configuration: docs/main_branch_protection.json.
Every code or plan change lands through an approved PR; do not weaken protection to merge.
Every PR also updates README.md content in the same PR. The required `stdlib-tests` workflow
checks this against the PR merge base; reviewers verify accuracy, not just a changed file.
Merged temporary source branches are automatically deleted by GitHub repository settings.

**Status (2026-12-12):** GS-01/02/03/04 and GS-12 are complete; GS-05
remains in progress, GS-13 capacity is unapproved, and the full-year lake and
deployed demo are NOT complete. GS-05 source→typed row-value parity matched
all **7,292,731** Jan-2 physical rows. Merged #49 added local silver
publication, deterministic event/carry contracts and one-day YARN/HDFS
`heard_at`/`positions` read-back (7,292,731 rows each, app `_16250`); #51
added row-level cleanly-framed quarantine (issue #22 closed). The local POSIX
atomic snapshot publisher is **not** an HDFS selected-snapshot/recovery
implementation; 2024-export sentinel authority remains unresolved (see
[source/field contract](docs/data_dictionary.md)). A draft
`lake.hdfs_publication` protocol is synthetic-only: no backend, cross-host
lock or remote verifier has yet been cluster-tested. It does not complete the
selected-HDFS-snapshot gate.
Full-year execution belongs to GS-14 after GS-13 approval; the one-day run
does not prove annual capacity. [GS-05 evidence](docs/implementation_progress.md).
NYU Spark/YARN/HDFS runtime evidence and versions: [cluster environment](docs/nyu_environment.md).
Decisions and open gates: [execution board](docs/execution_board.md).
Concrete loopholes and their disposition: [review](docs/plan_review.md).
Confirmed weights: Technique 125, Technologies 125, Report 125, Innovation 40, Code quality 20
(435 total), supplied by the PO. [Tool/objective mapping](docs/technology_alignment.md)
separates implemented code from planned Spark/HDFS and recommended MapReduce/Dask demos.
Project-specific technology mandates still require confirmation; extra databases/brokers are
not automatically promoted because the Technologies category has 125 points.
Grading-facing view — per-member questions, course-technology coverage, report/demo plan:
[course alignment](docs/course_alignment.md). Weights/objectives are supplied; project-specific mandates and submission rules remain GS-16 inputs.
Interface ladder — every milestone ships a usable, honest UI that improves on the last:
[UI plan](docs/ui_plan.md). U0 (synthetic-fixture review console) is already runnable: `make ui`.

Each proposal question maps to one owner and one **minimum gradeable unit** built at pilot
scale by M2, so every member has a defensible result even if the full-year run slips:
Q1 gaps (GS-06), Q2 meetings (GS-07), Q3 identities (GS-08), Q4 replay (GS-09),
Q5 trust and scale (GS-10/GS-11). Full-year execution upgrades those answers, never replaces them.

## 1. Deliverable and limits of the claim

Build a reproducible Spark pipeline over the **complete published MarineCadastre 2024 release**,
producing coverage-qualified AIS gaps, sustained close-pair candidates, and identity/position
inconsistencies, with traceable evidence, replay-stream experiments, and scale measurements.
Use "candidate" and "apparent" throughout; neither intentional disabling, a cargo transfer,
a cloned physical hull, nor illegal conduct can be established from these signals alone.

Important source limits: NOAA describes one-minute filtering, geographic subsetting, exclusion
of Alaska, and correction of some identity attributes using AVID. This is not every original
US AIS broadcast, and raw identity churn is not recoverable from corrected fields.[1]

The 2024 listing contains 366 daily `.csv.zst` files, not the assumed ZIP naming convention.
The checked listing is saved in `docs/noaa_listing_snapshot.json`; listing presence is not
proof of successful downloads or complete radio coverage.[2]
January's 28-day coverage baseline reaches **2023-12-04…2023-12-31**. These are
baseline inputs only, not added evaluation days. GS-02 accepts just that bounded
2023 window (plus 2024) and constructs its URL from the validated year; GS-05
checks the identical URL in each source manifest. The 2023 listing/HEAD snapshot
(`docs/noaa_listing_snapshot_2023_12.json`) and two limited prefix scans
(`docs/gs14_dec2023_prefix_probe.json`) do **not** establish 28 complete files,
year-wide sentinel conventions, or GS-14 run authorization. T1's January month
template and pre-I/O URL checks are a separate change; full-month runs still
require the GS-13 capacity, per-owner quota/consent, ACL and retention gates.

**Required outcomes:** all listed days accounted for; three detector families evaluated even
when the conclusion is "not identifiable"; coverage uncertainty visible; replay latency with
correct clock semantics; a bounded evidence map; GFW overlap/availability report; fair Spark
versus single-node measurements. No preselected success rate or required Spark speedup.

**Non-goals:** enforcement decisions, proving deliberate concealment, discovering vessels that
never broadcast, satellite-image fusion, 2025, draught-change detection, trained suspicion
classifiers, and a public live-feed service. These must not consume core time.

**Rubric-conditional components** (scheduled only if GS-16 shows the rubric rewards them;
each has a one-slide minimal demo in the course-alignment doc): Kafka + Avro ingestion,
MongoDB materialization, and a vector store for similarity **triage** only — similarity to a
flagged track is a lookup convenience, never evidence about either vessel.

## 2. Architecture and dependency order

```text
source listing + reference metadata -> versioned ingestion manifest
  -> raw published files (immutable, checksummed)
  -> bronze typed rows + parse quarantine + provenance
     -> identity evidence branch (before motion cleaning/segmentation)
     -> observation-QC branch -> silver tracks + segments
     -> coverage grid (unique-vessel evidence, leave focal vessel out)
  -> versioned detector candidates + suppressed/unknown audit records
  -> gold snapshot + manifest -> bounded map / optional Mongo materialization
  -> held-out review, GFW comparison, scaling report

frozen silver slice -> event-time replay -> supported stateful detectors
                    -> provisional/final events + processing metrics
```

M0 ingestion and schema precede M1 cleaning/coverage; M1 precedes M2 detectors; a frozen M2
release precedes M3 full-year execution and M4 final evaluation. GFW access, reference-layer
checks, environment checks, and benchmark harness discovery start in M0, not the final week.

- HDFS + Parquet + Spark SQL/DataFrames remain the batch target. Default physical partitions
  are **UTC date only**. An H3 candidate index, if used, is a column, not a high-cardinality directory key.
- Repartition/sort by MMSI for track windows and by time/spatial key for pair candidates;
  file partitioning alone does not satisfy either shuffle layout. Preserve full published
  sampling in bronze and identity evidence; use detector-specific views only after measuring
  how sampling changes results. Target 128–256 MiB output files as an initial tuning range.
- Decide Hadoop MapReduce requirements with the course rubric in M0 (GS-16). If required, build
  a two-stage coverage job: deduplicate `(cell, 15-minute bin, MMSI)`, then count vessels.
  Hourly summaries are a separate rollup, not a substitute for within-gap support. Cross-check
  exact output against Spark. Merely counting messages is not peer coverage.
- A Bloom filter is a legitimate course-topic fit in two places: "MMSI active in the prior
  window" prefilters and "event ID already published" checks, both to avoid a full shuffle.
  Configure and then **measure** the false-positive rate; a membership hit is a maybe, so any
  decision that must be exact still needs the join. Never filter evidence through it.
- Use Spark expressions for hot-path distance/time arithmetic. Sedona is optional after a
  version/cluster compatibility spike; do not add another distributed stack just for fashion.
- DuckDB is the primary single-node comparison. No claim that the GFW BigQuery/Dataflow code
  can execute unchanged on Spark; those repositories are architectural references.[9][11][12]
- File replay is the required streaming experiment. Kafka/Avro and Mongo are gated integration
  extensions unless the rubric requires them. A file-replay result is not a real live-feed result.

## 3. M0: prove the data and runtime before scaling

Owner: T4 integrates; T5 owns measurement/access; all roles review the contract.

1. Confirm assignment deadline, required technologies, grading rubric, team availability,
   cluster scheduler, storage quota/replication, executor allocation, and egress rules. Names
   are not assigned by this plan; assign every role at kickoff. Record these in the board.
2. Obtain one small **bounded row prefix** to check the exact header, parse rules, compression,
   UTC interpretation, units, and sentinel values. Then ingest three contiguous complete
   days for plumbing. A truncated prefix is not a daily sample for detector statistics.
3. Inspect contiguous windows in different months/traffic regimes before picking calibration
   and held-out sets. January 1–3 is only the smoke test, not representative US traffic.
4. Pin source URL, retrieval time, dataset vintage, HTTP size/ETag if supplied, local SHA-256,
   file date, schema version, row counts and parse errors. Download to `.part`, validate,
   rename atomically. Retry with a bound; never mark a truncated/corrupt day complete.
5. Verify a `.csv.zst` decoder in the selected runtime. Decompress/convert one file per task
   into manageable Parquet files; do not assume that a compressed daily file is splittable.
   A GeoParquet substitute requires a provenance/row-count/schema/loss comparison first.
6. Acquire versioned port, coastline and boundary metadata. Confirm real access and applicable
   use/redistribution terms instead of assuming every product is CC0. Do not redistribute
   third-party data by default. WPI port coordinates are not a comprehensive anchorage mask.
7. Test GFW authentication, a tiny 2024 query, pagination and MMSI-to-vessel-ID mapping. Record
   usable event types, coverage, dataset version, limits, terms and attribution. Cache permitted
   responses and request parameters. No token means BLOCKED, not zero reference events.
8. Identify the actual cluster first: an NYU HPC login (Peel/Greene-style `module load` +
   `pyspark --deploy-mode client`, with course data under a shared HDFS path) is the likely
   target, but access, quota and module versions are unverified leads, not facts.
   Verify Java/Python/Spark/Hadoop/Scala connector compatibility on the actual cluster; pin a
   tested environment/lock before M1. The current requirements are provisional; local unit
   tests alone are not proof of Spark, Docker, Kafka or Mongo readiness. Package the project
   for executor imports; prove a clean worker can import it. `data_root` is the sole base URI:
   resolve layer paths from it and log them before IO. No independent local-path defaults
   may override an HDFS root. M0 provides a local profile and a tested cluster profile.

**Capacity gate.** Measure compressed bytes C, bronze B, silver S, gold G, spill W, conversion
scratch T, checkpoints K and output staging/old-snapshot overhead O on representative pilot
windows. Project physical storage as `sum(replication_i * retained_bytes_i)` across all
retained layers (including checkpoints/staging on HDFS), plus separately budgeted local
spill and conversion scratch. Do not multiply local disks by HDFS replication or omit
replication for checkpoint files stored there. Account for retained
versions, logs, source caching and a reserved headroom fraction (initially 30%). Download and
compute durations must come from measured bytes/s, rows/s and pair-candidate growth; use a
range, not a linear promise based only on three quiet days. Do not start a full-year run until
quota and deadline fit. The original 335 MB/day estimate is not a capacity plan.

**M0 exit:** validated complete pilot files, frozen column semantics, a usable or explicitly
blocked GFW path, tested runtime, signed-off scope and a measured capacity worksheet. No
pipeline stage can be marked done merely because its command prints a TODO and exits zero.

## 4. M1: evidence-preserving data contracts

Detailed field policy: [data dictionary](docs/data_dictionary.md). Starter configuration:
`configs/config.yaml`; it is a design contract, not yet a wired pipeline configuration.

### Cleaning and conservation

- Keep identifiers as strings. Validate the 9-digit MMSI syntax without repairing malformed
  values; quarantine invalid records with raw values and reasons. Parse time in UTC.
- Validate coordinate and numeric ranges, but do not silently drop high-speed fixes,
  same-time conflicting positions, names, or positions near land. Preserve evidence before
  track cleaning; coarse coastline polygons cannot decide that an inland-water fix is invalid.
- Build a separate `heard_at` timeline from every report with usable MMSI/time, even if
  coordinates or speed fail QC. Position cleaning must not invent a transmission gap:
  a sea/bad-coordinate/sea sequence still has a report at the middle time. Unknown-position
  reports may break geometric evidence, but are not silence. Invalid MMSI/time and parse
  losses remain explicit uncertainty rather than attributable vessel gaps.
- Deduplicate only identical normalized observations, with multiplicity/provenance retained.
  Same MMSI/time with different positions is not an exact duplicate. Provider-modified static
  fields get an `identity_provenance` flag; missing names never become a new identity.
- Reconcile per file: raw rows = parse-rejected + typed rows; typed rows = retained unique
  observations + duplicate excess. Report every subsequent filter's exclusive disposition.
  **Gold event counts are not expected to equal observation counts.**
- PO-approved GS-05 → GS-07 handoff: `silver/positions` contains only valid-position
  receipts, retaining same-time contradictory fixes with explicit conflict flags;
  `silver/heard_at` separately retains usable receipts even when positions fail QC.
  Reported SOG is nullable and missing speed is never slow by default. GS-07 derives
  candidates from H3 or an equivalent conservative cover, with brute-force parity, plus time
  bins (not stored by GS-05). By PO decision on #8 it uses an equivalent latitude-band /
  longitude-cell cover with exact distances and does not read `h3_resolution`.
  Field names, types, nullability and the remaining implementation gates are in
  [the silver positions contract](docs/silver_positions_contract.md). A bounded
  in-memory `project_evidence` now derives receipt/position rows and computes exact
  raw-tuple multiplicity plus same-time positioned conflicts; the proposed GS-06
  [`silver/heard_at` contract](docs/silver_heard_at_contract.md) pins nullable
  coordinates and receipt provenance. This is not full-day Spark grouping, a
  persisted typed lake, or an atomic snapshot publisher. `verify_input_set`
  now rechecks latest GS-02 manifest entries against the complete compressed files
  and derives an order-independent input-set identifier; it does **not** bind
  arbitrary projected rows to those files or authenticate the publisher.

### Boundary/state policy

- Compare against a reference run that globally sorts the entire pilot window. Partitioned
  runs must emit the same event identities and evidence under different input chunk sizes.
- Carry the last eligible fix per MMSI, conflicting-fix buffers, and active encounter state
  across days/months. Gap extraction occurs **before** splitting tracks at gaps. Clone checks
  consume the evidence branch, not a cleaned-away conflict list.
- Bound state with explicit horizons. Gaps beyond the configured review horizon are retained
  as long-gap/unknown, not forgotten. Stream eviction emits a censored record. Carry-in and
  carry-out data around the year are context only; events belong to the date of their start.
  Missing context at year or file boundaries is flagged left/right-censored, never "no gap".
- Keep ingestion holes separate from RF sparsity. No file, corrupt file, and low traffic are
  distinct states; missing input cannot support an intentional-gap claim.

### Event contract and reruns

Define and test one versioned schema before detector implementation: `event_id`, `alert_id`,
`schema_version`, `detector`, `detector_version`, `config_hash`, `source_snapshot`, `run_id`,
`participants` (sorted unique MMSIs), `window_start`, `window_end`, `event_date`,
`geometry` (GeoJSON `[lon, lat]`), `status`, `coverage_status`, `evidence_refs`,
`evidence`, nullable `triage_score`, `limitations`, and `observed_at`/`emitted_at` for replay.
Statuses: `provisional`, `final`, `retracted`, `censored`; confidence is not a crime probability.
A gap's anchor geometry describes known endpoints, never a fabricated missing track.

A provisional stream episode has a persisted `alert_id`; `event_id` remains null until
finalization. Final event identity uses detector/version/config/source snapshot, participants,
and the earliest qualifying observation key after the allowed-lateness window closes; run ID
is excluded. Finalization attaches the canonical event ID to the alert ID. Earlier late data
or episode merges must produce explicit revisions/retractions and aliases, not duplicate
final events. Batch/replay parity compares canonical final IDs, not arrival-order alert IDs.
Cross-snapshot results use explicit lineage mappings, not assumptions of identical IDs.

Identifiers/versions are strings; participants are unique 9-digit strings; UTC timestamps
use one precision/format; `event_date` derives from window start; scores are nullable finite
numbers in [0,1]; statuses/coverage are closed enums. `window_end` may be null for provisional
or right-censored records. Geometry is nullable with an explicit reason when no valid position
exists. Evidence is a versioned typed object plus resolvable row references, not arbitrary
unvalidated JSON. GS-05 implements schema validation and detector-to-evaluator/UI adapters.

The selected gold snapshot is written to a new staging directory, validated, then
published by an atomic manifest/pointer step supported by that filesystem. Never blind append
on rerun or overwrite the entire lake. Concurrent writers to one logical partition are
serialized. Failure before publish leaves the previous snapshot readable.

Mongo, if used, is only a materialization: unique event ID, idempotent upserts, explicit
GeoJSON order/2dsphere index, and read-back counts against the selected gold manifest. Old
snapshot records must not remain mixed into the active view. The skeleton's unsafe append
helper is disabled until this protocol exists.

**M1 exit:** row reconciliation, exact-duplicate/conflict fixtures, snapshot rerun/recovery
checks, and boundary parity tests pass. Coverage job agrees with its single-node oracle.

## 5. M2: three detectors with explicit abstention

All numbers below are **starting hypotheses**, not validated rules. Exact comparison
operators, sensitivity sweeps and unknown-data behavior are in [thresholds](docs/thresholds.md).

### T1 — coverage-qualified gaps, not proven dark ships

1. Form consecutive-report gaps per MMSI using the `heard_at` timeline, initially at
   60 minutes; attach valid location evidence separately.
   Stratify observed cadence by class/type/area; one-minute publication filtering is not a
   guarantee of one received report per minute. Preserve duration and endpoint quality.
2. Evaluate **distinct other MMSIs**, excluding the focal vessel, in geodesic endpoint
   neighborhoods over 15-minute intervals. Compare to a trailing same-area/time-of-week
   baseline using only earlier data. Retain both peer counts and baseline availability.
3. Classify `supported`, `coverage_drop`, or `unknown`. Initial supported rule: enough peers
   in at least 80% of relevant bins, adequate historical baseline, no ingestion holes, and
   endpoints sufficiently close for that neighborhood comparison to be meaningful. A strong
   peer count is evidence of reception for those peers, not the missing ship's radio.
4. Low counts without a credible baseline remain unknown; do not automatically call them
   receiver outages. A system-wide observed drop is `coverage_drop`, not a confirmed outage.
5. The missing route is unobserved. Far-separated endpoints, boundary departures, long gaps,
   sparse baseline, weak endpoint quality, or changing coverage cause abstention. Report
   endpoint-supported silence separately; never draw a straight line as the ship's path.
6. Test focal-only removed reports against simultaneous local report removal, sparse normal
   traffic, cross-boundary travel and missing-source-file cases. Synthetic recall measures
   recovery of injected omissions only, not recall of deliberate AIS disabling.

### T2 — sustained close-pair candidates

1. Filter valid slow fixes but retain unfiltered audit rows. Generate candidates from **all
   intersecting neighboring spatial cells and adjacent time bins**; same-cell-only joins
   miss boundary pairs. H3 provides grid traversal, but grid hops are not meter distances.[6]
2. Use a conservative candidate covering whose completeness is checked against brute-force
   geodesic pairs on small windows, including cell corners, high latitudes and the dateline.
   Choose the covering radius/resolution from that check, not an assumed one-ring guarantee.
3. Apply exact spherical/geodesic distance and timestamp checks. Prototype defaults: 500 m,
   both SOG <= 1 knot, report-time separation <= 60 seconds, sampled contact span >= 2 hours.
   Do not assert continuous contact between distant samples; no interpolation across long gaps.
4. Canonicalize participant pairs and deduplicate cross-cell/time expansion. Merge ordered
   contacts only when adjacent supported contacts are <= 5 minutes apart. Split otherwise;
   two short contacts separated by hours cannot become one two-hour encounter.
5. Port/anchorage context is a confound flag. Initial 10 km port-distance exclusion must carry
   reference-layer coverage/uncertainty. WPI-only results are "far from listed ports", not
   definitively offshore. Unknown reference coverage is not equivalent to far from port.
6. Bucketing reduces candidates but is still quadratic within dense buckets. Log bucket-size
   distributions, pair counts, skew and spills. Oversized buckets get a spatial subdivision or
   index path with parity checks; never silently truncate crowded buckets or cap pairs.
7. Report co-travel, fishing, pilot/tug activity, waiting and drifting as plausible alternatives.
   No proximity observation proves a transfer. Compare a separate GFW-aligned variant without
   tuning the primary detector on the eventual holdout agreement.

### T3 — identity/position inconsistency, not established spoofing

- Implied-speed outliers: positive elapsed time only; initial 50-knot review threshold is not
  a universal physical impossibility. Use class-sensitive sensitivity analysis and persistence
  across multiple observations. A single outlier may be a bad fix.
- Same-time identical points are duplicates. Same-time separated points are conflict evidence,
  not infinite-speed travel. Near-simultaneous separation is a cloning **candidate**, not proof
  that two transmitters exist. Test clock errors and repeated alternating tracks.
- Preserve raw conflict evidence before segmenting; segmentation supports the interpretation
  and must not erase the very behavior under study.
- Static-name/type changes are exploratory only: normalize whitespace/case for counting,
  preserve original values, check temporal persistence and legitimate reassignment. NOAA's
  identity corrections make raw broadcast-churn rates non-identifiable from this source.[1]
  If field provenance is insufficient, report that limitation rather than fabricating a result.
- GS-08 status (completed): a pure-Python reference (`ghost_ships.detectors.identity_evidence`)
  keeps duplicate, same-time conflict and positive-dt speed paths separate, bounds implied speed
  for clock error, requires persistence for multi-track candidates and reports static-field
  provider-correction limits. A local-mode Spark path (MMSI-partitioned, same decision code on
  executors) is parity-tested against that reference, `identity_evidence_silver` feeds one GS-05
  `silver/positions` day into it, and the YARN run on the published 2024-01-02 day
  (`application_1788279331828_16639`, 7,292,731 rows) is committed as
  `docs/gs08_silver_day_yarn_run.json` with its status file. Deferred and out of the acceptance
  text, not done: multi-day runs, cross-window state with GS-09, class-sensitive thresholds and
  the versioned GS-05 event schema.
  See [Q3 identity evidence](docs/q3_identity_evidence.md).

### Ranking

Use detector-specific evidence measures first. Any combined score is explicitly an
**uncalibrated review-priority heuristic**, never a probability. Missing/unexecuted detectors
are unknown, not zero. No draft weight for a detector outside scope. Do not train weights on
GFW pseudo-labels and then claim GFW is an independent validation set. Report sensitivity to
weights and observation exposure; frequent reporters must not win merely by message count.

**M2 exit:** all deterministic correctness fixtures pass; a blinded calibration review and
uncertainty table exist; parameters are frozen before holdout; unresolved false-positive
mechanisms are documented. Passing means valid implementation/evaluation, not a fabricated
precision target. An uninformative detector stays visibly experimental, not silently promoted.

## 6. T4: replay semantics, state and latency

A draft single-MMSI pure-state fixture on this branch emits provisional,
retracted and `unknown` transitions, but **not** final/censored GS-06 events:
there is no verified source window, coverage classification, canonical GS-06
ID or file/sink/checkpoint integration. Out-of-order and same-time conflicting
receipts fail visibly rather than silently losing evidence. It does not meet
the replay MVP, GS-09 acceptance, batch parity or sink-ack latency gate below.

Required replay MVP: positional inconsistencies plus provisional/final gap lifecycle.
Streaming encounters are optional because pair state and two-hour evidence need a separate
feasibility gate. Batch window code is not automatically a supported streaming query.

- Replay a frozen slice at stated speed with original `event_time`, wall-clock `ingest_time`,
  replay-clock mapping, deterministic order and controlled late/duplicate schedules.
- Define `eligible_at` as when required evidence becomes available: a two-hour event cannot
  be observed at first contact; a closed gap requires a returning report. An open-gap timer
  produces a provisional "not heard recently" event, never a final conclusion.
- Report separately: evidence-acquisition delay in event time; processing delay from eligible
  evidence ingestion/timer firing to sink acknowledgement; finalization delay due to lateness.
  The initial 60-second processing target excludes unavoidable evidence duration. Never
  subtract a 2024 AIS timestamp from today's replay wall clock.
- A 15-minute watermark is an allowed-lateness hypothesis, not a promise of 60-second final
  alerts. Watermarks may stall when no new data arrive; timeout/idle-stream behavior must be
  tested for the selected API. Distinguish wall-clock provisional timers from event-time
  finalization and persist state/checkpoints across restarts.[5]
- All live features are as-of the decision time: no future-return endpoints, later metadata,
  full-year identity counts or retrospective coverage may affect a past provisional alert.
  A test that changes only future records must leave earlier emitted alerts unchanged.
- Bound per-vessel state, record eviction/censoring and drop-late counts; define statuses and
  deterministic update IDs. Test out-of-order evidence, duplicates, restarts, full idle input,
  late corrections and state-horizon overflow. Never delete checkpoints in routine cleanup.
- For `foreachBatch`/Mongo do not claim exactly-once from Spark alone: sink retries require
  idempotent writes. Batch IDs and event IDs serve different deduplication purposes.[5]
- After lateness closes, replay final events must equal batch output on the same eligible
  observations. Report exclusions/censoring; do not hide parity failures behind "approximately".

## 7. T5: evaluation that cannot validate itself

### Held-out manual and injected evaluation

Choose fixed calibration and untouched held-out time/region slices before threshold tuning;
include sparse/dense traffic, seasons and vessel classes. Group event fragments so the same
candidate cannot appear in both sets. Use a separate unseen-MMSI slice when claiming
cross-vessel generalization. Freeze dataset/config hashes and a reproducible sampling seed.

Per detector, initially review 50 randomly sampled flagged events and 50 eligible unflagged
windows from the holdout, stratifying by coverage and traffic; expand if too few are adjudicable.
Two reviewers label independently, blinded to GFW and rank: `pattern_supported`,
`pattern_not_supported`, `insufficient_evidence`, with a rubric and reason codes. Resolve
conflicts explicitly and report inter-reviewer agreement. These labels assess the AIS pattern,
not criminal intent. Map inspection alone is not ground truth of a transfer or shutdown.

Report sample counts, sampling probabilities/weights, adjudicable support rate with intervals,
unknown fraction, and worst/best bounds counting unknowns either way. Flag-only labels cannot
estimate recall. Unflagged review is a miss audit unless its probability sample and sampling
frame support a population estimate. Use Wilson intervals for unweighted binomial support
and design-aware intervals for stratified/weighted estimates; state the method. Before opening
the holdout, GS-10 must predeclare minimum adjudicable evidence and interval-width/usefulness
criteria for promoting a detector out of experimental status. Those decisions are currently
unset, so promotion is BLOCKED. All-unknown or insufficient-event samples return unavailable,
not 100% accuracy; do not cherry-pick replacements to meet a quota. A poor or inconclusive
result may complete a research question honestly, but does not validate a usable detector.
Injected cases provide known detector-correctness tests; do not present those results as
real-world precision/recall. No labels/results exist yet.

### GFW external agreement, not ground truth

GFW events are algorithmic apparent activity with missingness and uncertainty; API encounter
coverage depends on vessel/event types, so reference absence is not a negative label.[3][4]

- Freeze a dated dataset/version and permitted response cache, exhaust pagination, audit
  duplicates, map time-valid vessel IDs to MMSIs, and explicitly restrict to comparable
  dates, geography, vessel classes, and event definitions. Query failure is not an empty match.
- Match **identity first**: an encounter needs the same unordered pair; a gap needs the same
  vessel. Then require temporal interval overlap (predeclared tolerance), compatible type
  and spatial proximity. Use one-to-one assignment; deduplicate duplicated reference events.
  Ambiguous identity mapping is excluded with a reported count, not guessed.
- Separate both denominators: fraction of eligible project events matched, and fraction of
  eligible reference events recovered. Show unmatched and excluded counts. Zero eligible
  reference overlap means N/A, never 0% precision. GFW does not validate every T3 anomaly.
- GFW AIS-disabling criteria include at least 12 hours and offshore/satellite reception
  conditions. A one-hour terrestrial coastal gap is not the same target; a comparable subset
  may be empty. Report that domain mismatch honestly rather than relaxing matching until
  agreement looks good.[4] GS-04 must distinguish the actual returned gap dataset from
  classified AIS-disabling products and record that version's definition; do not assume all
  products share one threshold. NOAA does not supply the GFW satellite-quality variables in
  this plan, so matching their selected events does not reproduce their classification rule.
- Do not retrain thresholds or scores after examining final reference comparisons. If you
  change them, name a new version and reserve a new untouched evaluation slice.

### Fair scale study

Use identical normalized inputs, semantics, output materialization and fixed workload IDs.
Compare DuckDB, Spark local on the same machine/resource limit, and cluster Spark separately.
Workloads: coverage aggregation, per-MMSI gaps/position anomalies, and encounter candidate join.
At one fixed input size, also vary executor cores over at least two allocations available on
the cluster (e.g. 1/2/4 where allocated) to distinguish scaling from simply changing hardware.
If only one allocation is available, explicitly limit the claim to engine/runtime comparison.

Run small/day, multi-day and monthly sizes after correctness parity, with one warmup and at
least three timed repetitions per feasible cell. Separate cold/startup/I/O from warm compute;
record cores/RAM, storage/network, versions, input rows/bytes, distinct vessels, candidate
pairs, output checksum/count, shuffle/spill, state size, peak memory and all failures.
Report median and spread, not best run. Integer counts/event identity must match exactly;
floating-point distance tolerance is declared before comparison. Report timeouts/OOM as such,
never infinite speedup. If Spark loses at every tested size, that is a legitimate result.

## 8. Milestones, ownership and stop/go gates

The deadline was **2026-11-29 (confirmed GS-00)**: hard demo from a deployed site. The baseline calendar set on 2026-11-19 was M0 11-19, M1 lake 11-22, M2 detectors+U2 11-25, M3 full-year+U3 11-27 and M4 demo 11-29. **As of 2026-12-12, these delivery dates are missed targets, not completed milestones.** GS-05 has merged one-day typed/silver evidence and a YARN read-back, but no selected HDFS snapshot/recovery; GS-13 capacity is not approved. The PO directed a five-person, per-owner-quota sharding plan rather than a silent cut of the approved 366-day year; see [capacity worksheet](docs/capacity_worksheet.md). Other owners' live quota and cross-user access are unverified, and the shared filesystem has only 1.3 TiB available at the last read. Do not bulk ingest until those gates, seasonal measurements and explicit per-owner consent are recorded. The team/instructor must explicitly approve any revised scope; a partial demo must be labeled partial.

| Gate | Owner role | Deliverable / exit evidence |
|---|---|---|
| M0 feasibility | T4 + T5 | Source/runtime/access/capacity sheet, scope and deadline confirmed; **U0** review console runnable |
| M1 lake | T4 integrates; T1 coverage; T3 evidence | Reconciled pilot, versioned contracts, partition-boundary and rerun parity; **U1** pilot map+table on real snapshot |
| M2 detector release | T1/T2/T3; T5 review | Candidate logic verified, calibration audit, frozen holdout/parameters; **U2** review workspace used for the labelling itself |
| M3 scale + replay | T4 integrates lake/streaming; T1 owns full-year execution; T1/T2/T3 own detector jobs | All 366 source days accounted for, detector run manifests, replay state/latency/parity; **U3** replay console + manifest view |
| M4 report + demo | T5 evaluation; T2 map; all review | Holdout uncertainty, GFW availability/overlap, benchmarks, rehearsed per-member demo slots; **U4** demo build with five per-question views |

T4 is integration owner, not the sole data engineer: T1 implements coverage/its state + reference + full-year execution, T2 owns spatial enrichment/pairs and map, T3 owns evidence/QC + GFW probe + report/demo, T5 owns evaluation/scale, T4 integrates lake/streaming/capacity and PO duties.
A schema change requires affected owners' review before merge. Task dependencies and unresolved
choices are tracked in [execution board](docs/execution_board.md), not left as prose-only TODOs.

Full-year release gate is a manifest check, not a printed success message: every expected day
has a verified input and completion status; unresolved days mean incomplete. Annual event
summary includes censored/unknown counts, detector coverage and omitted populations. Full-year
comparison metadata are retained even when detailed map views load only small extracts.

**Scope cuts:** first remove 2025/SAR/ML/vector/draught, then Kafka/Avro/Mongo if not required,
then streaming encounters. Do **not** silently reduce the full-year promise to three months.
If full-year execution or any required rubric component cannot fit, stop and obtain explicit
team/instructor approval for a revised scope; report partial coverage as partial.

**Demo:** pick documented examples without claiming they are verified wrongdoing. Show source
and cleaning lineage, the observation pattern, uncertainty/counter-explanation, and a bounded
track excerpt. Show an unknown/negative case as well as a flagged case. Display measured GFW
and speed results only if available; otherwise show the blocker, never invented success text.
A missing GFW comparison leaves the proposal's external-validation question unmet unless an
alternative is approved. Report gate status as PASS, FAIL or BLOCKED with artifact evidence.

## 9. Repository inspiration: separate popularity from evidence

The original plan did not verify stars and overclaimed which projects were mature references.
`docs/repo_snapshot.json` records public GitHub API metadata retrieved on November 18, 2026.
These counts are a dated snapshot, not a scientific quality score.

| Repository | Stars at check | License field | Pattern adopted / limit |
|---|---:|---|---|
| apache/sedona | 2,430 | Apache-2.0 | Spatial partition/index/join ideas; optional dependency only after compatibility test.[7] |
| uber/h3 | 6,748 | Apache-2.0 | Spatial candidate indexing, followed by exact distances.[8] |
| duckdb/duckdb | 43,162 | MIT | Serious single-node SQL baseline, not an intentionally weak pandas comparison.[9] |
| keplergl/kepler.gl | 12,101 | MIT | Time-filtered layered evidence-map design; do not add a React app just to copy its appearance.[10] |
| GlobalFishingWatch/pipe-segment | 1 | Apache-2.0 | Separate noisy/shared-identity track segments; domain reference, not highly starred.[11] |
| GlobalFishingWatch/pipe-events | 1 | Apache-2.0 | Separate event lifecycle stages and versioned outputs; not drop-in Spark code.[12] |
| Anton-Geo/shadow-fleet-ais-detection | 0 | MIT | Cross-chunk state/candidate taxonomy reference only; not validated thresholds.[13] |

No code has been copied from these repositories. Inspect exact licenses/NOTICE files before
reuse, including separate data licenses; repository licensing does not license its input data.
Other originally named dashboard/SAR repositories are removed as design authorities until
reviewed. Our design decisions above are proposals to test, not claims that these repos prove
the detection method works.

## Sources

[1] https://www.fisheries.noaa.gov/inport/item/73064
[2] https://noaaocm.blob.core.windows.net/ais/csv2/csv2024/index.html
[3] https://globalfishingwatch.org/our-apis/documentation/docs/v3/events
[4] https://api-doc.globalfishingwatch.org/our-apis/documentation/docs/v3/general-api-doc/data-caveats
[5] https://spark.apache.org/docs/3.5.7/structured-streaming-programming-guide.html
[6] https://h3geo.org/docs/api/traversal
[7] https://github.com/apache/sedona
[8] https://github.com/uber/h3
[9] https://github.com/duckdb/duckdb
[10] https://github.com/keplergl/kepler.gl
[11] https://github.com/GlobalFishingWatch/pipe-segment
[12] https://github.com/GlobalFishingWatch/pipe-events
[13] https://github.com/Anton-Geo/shadow-fleet-ais-detection
