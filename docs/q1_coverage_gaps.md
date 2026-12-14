# Q1 coverage-qualified gaps (GS-06): reference semantics

Owner: T1. Code: `src/ghost_ships/detectors/coverage_gaps.py` (single-node reference, also the
oracle the Spark job must match). Tests: `tests/test_coverage_gaps.py`. Thresholds are read from
`configs/config.yaml` (see [thresholds](thresholds.md)); a missing key fails closed. Synthetic
fixtures plus one bounded real-data pilot (below). Spark version:
`src/ghost_ships/detectors/coverage_gaps_spark.py`, parity tests `tests/test_coverage_gaps_spark.py`
(section "Spark run"). A whole pilot run on Spark/YARN from raw files on HDFS matches the oracle
exactly (section "Spark on YARN"); no lake results yet.

## Pipeline, exactly

1. **heard_at timeline.** Every receipt with a usable MMSI and time is a heard point, even if
   its position is unusable. Same-second receipts collapse to one point (order-independent):
   identical fixes are one observation; two different valid fixes for one MMSI at one second are
   a conflict, so the point stays heard but no position is chosen. Position QC never removes a
   heard point, so it cannot manufacture silence.
2. **Gap.** Consecutive heard points more than `dark_gap_min_minutes` apart (strictly greater).
   Endpoint positions are the positions of those two heard points; the route between them is
   unobserved and never drawn (geometry is a two-point MultiPoint, or null with a reason).
3. **Abstention checks** (any one makes the gap `unknown`, reasons recorded):
   `long_gap` (> `dark_gap_max_review_hours`), `ingestion_hole` (a source day in the gap is not a
   validated input), `endpoint_conflict` (contradictory same-second fixes at an endpoint; geometry
   is null), `endpoint_no_position`, `endpoints_far_apart`
   (> `coverage_max_endpoint_separation_km`), `insufficient_baseline`, `zero_baseline`.
4. **Peer coverage.** Bins of `coverage_bin_minutes` that intersect the open silence. Per bin,
   only peer reports strictly inside the silence count (after the last focal receipt and before
   its return; reports in the same bin outside that interval are ignored). For each endpoint,
   count distinct OTHER MMSIs with a valid position within `coverage_radius_km`; the bin's count
   is the smaller of the two, so both endpoints need evidence. Repeated messages from one peer
   count once; the focal vessel never counts.
5. **Baseline, prior-only.** The same bins shifted back by whole weeks, k = 1 ..
   `coverage_baseline_days` // 7 (4 for 28 days), clipped to the shifted silence interval in the
   same way. A week counts only if it lies wholly inside the
   loaded window and all its days are validated inputs. Baseline = mean of weekly mean peer
   counts; at least `coverage_min_baseline_windows` weeks are required. Later data never enter.
6. **Classification**, in this order: any abstention reason gives `unknown`; observed/baseline
   ratio below `coverage_min_baseline_ratio` gives `coverage_drop`; supported-bin fraction
   (bins with at least `coverage_min_distinct_peers`) at or above
   `coverage_min_supported_fraction` gives `supported`; otherwise `unknown` (`sparse_peers`).
7. **Censoring.** A vessel still silent when the loaded window ends gets a `censored` record
   (`window_end` null, coverage `unknown`). Nothing is inferred before a vessel's first receipt.
8. **Identity.** `event_id` hashes detector, version, config hash, source snapshot, MMSI and the
   gap's first heard time; run ID and input order are excluded. Censored records carry `alert_id`.
   The pilot runner derives `source_snapshot` from the SHA-256 of every input file it re-verified
   and records those hashes, so different inputs cannot share event IDs.
9. **Chunk parity.** `detect_chunked` processes time-partitioned chunks (e.g. UTC days) carrying
   each MMSI's last heard point, and must equal the global-sort `detect` (tested).

`supported` means only that other vessels near both endpoints were heard at normal levels during
the silence. It is reception evidence for those peers, never proof about the focal vessel's radio
or intent. `coverage_drop` is an observed drop, not a confirmed receiver outage.

## Decisions for team review

- **Data window.** The baseline needs the four weeks before any evaluated gap. The 3-day January
  pilot can only yield `insufficient_baseline`; gaps before 2024-01-29 can never have a full
  2024 baseline. The Q1 dev window should be February (or later) with the preceding four weeks loaded.
- Endpoint position comes from the bounding heard points only; a nearby valid fix is not borrowed.
- Neighbourhood: peers must be near each endpoint separately (per-bin minimum), not the union.
- Edge bins count only reports inside the silence; this is stricter for gaps that start or end
  mid-bin.
- No left-censored events are emitted (a vessel's first appearance is not treated as a gap end);
  PLAN mentions left/right censoring, so this is recorded here for review.
- `coverage_drop` takes precedence over `supported` when traffic is far below baseline.

## Bounded real-data run (interim, no lake)

`python3 scripts/q1_pilot_run.py [--eval-date D] [--write-doc]` (`ghost_ships.detectors.q1_pilot`;
`--write-doc` writes `docs/q1_pilot_summary_<month>.json` once, never the reviewed February file) runs this
reference detector on real NOAA daily files while the GS-05 lake does not exist. Scope: one
evaluation day (default Monday 2024-02-05) and the same weekday 1-4 weeks earlier as baseline,
in one region (`ny_bight`: 40.20-40.90 N, 74.30-73.30 W, plus a margin equal to
`coverage_radius_km`). Every input file is re-verified (size, SHA-256, full decode) first; an
unverified baseline day is an ingestion hole.

Kept: on the evaluation day every receipt of each vessel seen with a valid position in the core
region (anywhere, with or without position, so heard_at is complete), plus positioned receipts of
anyone in the margin box; on baseline days, positioned receipts in the margin box only. Counted:
closed gaps that start on the evaluation day with both endpoints in the core region. Gaps on other
days, with an endpoint outside the core, or without endpoint positions are reported as excluded.
Event rows (vessel identifiers) stay in git-ignored `data/gold/q1_pilot/<run>/`; the committed
`q1_pilot_summary.json` holds aggregate counts only.

Limits: one day and one receiver-dense, port-heavy region is a pilot, not a dev month or a
representative sample; pure Python, not the Spark pipeline; gaps that began before the first
receipt of the day are not seen.

## First real-data result: 2024-02-05, New York Bight (pilot)

Aggregate record: [q1_pilot_summary.json](q1_pilot_summary.json) (detector `gs06-oracle-0.2`,
source snapshot `77597ffc1a62…`, derived from the SHA-256 of the 5 re-verified inputs). Inputs:
Mondays 2024-01-08/15/22/29 as baseline and 2024-02-05 evaluated; 36.3M rows read, 1.21M
receipts kept, 0 rows with invalid or outside-day timestamps. Run time 334 s.

| Disposition of all 2,640 detector events | Count |
|---|---:|
| Counted (closed, starts 2024-02-05, both endpoints in core): `supported` | 89 (62 vessels; one vessel has 9) |
| Counted: `coverage_drop` | 0 |
| Counted: `unknown` | 5 (4 `sparse_peers`, 1 `endpoints_far_apart`) |
| Excluded: an endpoint outside the core region | 25 |
| Excluded: other day (artefacts of loading only same-weekday baseline days) | 2,127 |
| Right-censored, evaluation day / baseline days | 98 / 296 |

Every event is in exactly one row (2,640 of 2,640, checked by the runner).

**Effect of the PR #27 review fixes.** Counting only peers heard inside the silence and requiring
both endpoints lowered peer counts in 85 of the 94 counted gaps; no classification changed in this
dense harbour (lowest supported-bin fraction 0.91, observed/baseline 0.82 to 1.58). No
contradictory same-second endpoint fixes occurred on this day.

**Reading it.** 80 of the 89 supported gaps begin and end less than 100 m apart: stationary
vessels in or near the port that went silent for hours (median 204 min) while other vessels near
both endpoints were heard at normal levels. So in this receiver-dense harbour, `supported`
correctly says reception was fine for nearby peers, but it mostly describes vessels at berth or
anchor going quiet, which has ordinary explanations (transmitter off or low power at the dock,
local shadowing at a berth, small craft). It is not evidence of concealment. No `coverage_drop` on
this day is expected for a dense, well-covered area.

**Worked examples** (vessel identifiers withheld; event IDs trace to the git-ignored run):
- *Supported, stationary* (`342601a7…`): 204 min silence, endpoints 2 m apart, 147-186 distinct
  peers near both endpoints in each of 15 bins, baseline mean 154 over 4 weeks (ratio 1.12).
- *Supported, moving* (`ebd5aa47…`): 89 min, endpoints 1.4 km apart, 15-18 peers per bin, ratio 0.96.
- *Unknown, sparse* (`75715670…`): 60 min, 1-5 peers per bin (2 of 5 bins reach 5), so the
  detector abstains even though the baseline exists.

**Implications for Q1.** Report results split by stationary vs moving endpoints, and use the
GS-03 anchorage layer (and ports once available) as context before discussing any gap. A second
region away from a major port would show whether `supported` behaves differently offshore.

## Spark run (partitioned)

`coverage_gaps_spark.detect_spark(spark, receipts_df, cfg, ...)` takes a DataFrame with columns
`mmsi, t, lat, lon` and returns one JSON event per row, in the oracle's schema.

| Step | Spark operation | Why it matches the oracle |
|---|---|---|
| heard_at | `groupBy(mmsi, t)` + `collect_set` of valid fixes | >1 distinct fix = conflict (heard, no position); identical fixes = one point; invalid fixes stay heard |
| gaps | `lead(t)` over `Window.partitionBy(mmsi).orderBy(t)` | each vessel's successor found inside its partition; no global sort |
| peer counts | explode each silence into coverage bins and k = 0..N week shifts; equi-join with positioned receipts on (bin, latitude band); exact haversine; `countDistinct(peer)`; min over both endpoints | same clipping (strictly inside the shifted silence), focal exclusion and both-endpoint rule |
| decision | executors call `coverage_gaps.decide_coverage` and `_event` | thresholds, rounding, reason order and IDs are the same code, so they cannot drift |

The latitude band (height = radius / Earth radius, widened 0.1%) is only a pre-filter: great-circle
distance is never smaller than Earth radius x latitude difference, so every true peer lies in the
centre's band or an adjacent one. Distance defaults to Spark built-in expressions (same formula as
`geo.haversine_m`); `distance="udf"` uses the Python function itself, kept for the course's
UDF-vs-built-in comparison. The two could disagree only for a peer within about a nanometre of the
radius.

Evidence (local, `make test-spark`, Spark 3.5.3): complete event dicts identical to the oracle for
every fixture scenario (all three states, every reason, censoring, conflicts, clipping, both
endpoints), three seeded random 25-vessel / 30-day datasets with bad fixes, duplicates and
same-second conflicts, 1 vs 4 vs 7 shuffle partitions with reversed input order, and UDF vs
built-in distance. Real pilot parity: `python3 scripts/q1_spark_parity.py --run <oracle run dir>`
re-verifies the source hashes, re-runs on Spark and compares all events.

**Real-pilot result (2026-11-29, local[*], 16 shuffle partitions, built-in distance):** the oracle run
`run-20261128T165328Z` (2024-02-05 NY Bight, snapshot 77597ffc..., config 00172a02a29e41bf) and the
Spark run produced the same 2,640 events with zero missing, zero extra and zero field differences
(89 supported / 0 coverage_drop / 5 unknown). Inputs: 1,211,646 receipts. Time: 102.6 s Python
file reading (shared), 7.9 s frame build, 30.6 s Spark detection and collect, on a laptop. Aggregate
record (no vessel identifiers): [q1_spark_parity.json](q1_spark_parity.json).

## Spark on YARN (whole pilot from raw files on HDFS)

The local parity run above still read the files in Python on one machine. On the cluster the whole
pilot runs in Spark. `ghost_ships.detectors.q1_spark_input` hands each raw day to one task with
`binaryFiles` (from HDFS on YARN). The task hashes the exact bytes it received (SHA-256), then
decodes and parses those same bytes as one stream with the oracle's reader settings (zstd CLI with
the oracle's flags, UTF-8 with replacement, `csv.reader` with newline="", frozen header first), so
quoted multi-line records are read exactly as the oracle reads them and the hash recorded for a day
is the hash of what was parsed. The executors then apply q1_pilot's own rules (MMSI pattern, GS-02
timestamp validation, outside-day quarantine, position validity, core/margin boxes). Focal vessels
are a distinct set joined back to the evaluation day; baseline days keep margin receipts only. The
receipts go to `coverage_gaps_spark.detect_spark` and the events are written to HDFS.

**Source binding.** Before any detection or output the job requires the hashes its tasks computed
to equal the spec's hash for every day, and after the events are written it collects them again from
the same parsed data (a partition lost and re-read in between is re-hashed) and requires them to be
unchanged; either mismatch fails the job. The runner's own checks (download, `zstd -t`, HDFS
read-back hash) are recorded as an attestation only; `compare` cross-checks that record against the
job's own input paths and hashes rather than trusting it.

```bash
python3 scripts/q1_yarn_parity.py spec --run data/gold/q1_pilot/<oracle run>   # laptop: freeze the run
python3 scripts/build_package.py --output build/ghost_ships.zip
# copy ghost_ships.zip, scripts/q1_spark_yarn.py, scripts/run_q1_spark_yarn.sh and q1_spec.json to the master
bash run_q1_spark_yarn.sh --root hdfs://NAMENODE/user/YOU/ghost-ships/q1-spark/run-UNIQUE --spec q1_spec.json
python3 scripts/q1_yarn_parity.py compare --run <oracle run> --events q1-yarn-events.jsonl \
    --summary q1-yarn-summary.json --runner q1-yarn-runner.json --write-doc   # laptop
```

The spec carries the oracle run's days, region, available days, source hashes, thresholds and
detector version; the job refuses a spec that does not match the packaged code. The runner
downloads each day from NOAA, checks its SHA-256 against the spec, runs `zstd -t`, uploads to a new
HDFS root and hashes the read-back copy. `compare` passes only if all 13 checks hold: same spec,
detector, config and source snapshot; the bytes Spark parsed hash to the oracle's sources, before
and after the run; inputs were HDFS paths; the runner's attestation lists exactly the expected
checks and uploaded each day to the very path the job read; same receipts and per-day counts; the
recorded event total and the status/coverage table (recomputed from the compared events) agree; and
every event is identical.

Tests (`tests/test_q1_spark_input.py`, 10 cases, run by `make test-spark`): synthetic days
with every record rule the oracle has (wrong width, blank line, bad MMSI/time, outside day, bad
position, quoted comma, quoted multi-line field, repeated header line, duplicates, same-second
conflict, a vessel focal only through a bad-time record) give the same receipts, counts and source
hashes as the oracle; the submitted job reproduces an oracle run end to end; a day whose bytes change
after the spec is frozen (only a vessel name, so the receipts would be identical) stops the job
before anything is written; a truncated day fails closed; and the comparator rejects each false or
missing claim (empty runner checks, wrong upload path, missing day, wrong consumed or after-run hash,
a status table that does not match the events, local paths, a different spec). Planted bugs in the
hash check, the hashing, the status recomputation and each runner cross-check are all caught.

**Cluster result (2026-12-08 UTC, NYU Dataproc, Spark 3.5.3 on YARN, Python 3.11):**
`application_1788279331828_14660` read the 5 verified days (2024-01-08, -15, -22, -29 and 2024-02-05;
36,320,724 data rows) from HDFS as 5 input partitions. The SHA-256 its tasks computed over the bytes
they parsed equals the oracle's source hash for every day, before detection and after output. It
selected the same 1,211,646 receipts and 386 focal vessels as the oracle with identical per-day
read/kept counts, and produced the same 2,640 events: 0 missing, 0 extra, 0 field differences (in
the study region 89 supported / 0 coverage_drop / 5 unknown); all 13 compare checks pass. Resources
were the cluster defaults: 2 executors x 1 core x 2 GiB (+1 GiB overhead), 64 shuffle partitions.
Time: 232.7 s to read, hash, parse and select (Python parsing in 5 non-splittable tasks on 2 cores
dominates) and 71.1 s to detect and write. One run on shared defaults, not a scaling measurement.
Record (aggregate, no vessel identifiers): [q1_spark_yarn_run.json](q1_spark_yarn_run.json); events
stay on HDFS and in the git-ignored run directory.

Superseded: `application_1788279331828_14646` (2026-12-07) produced the same 2,640 events (same
canonical events hash) with Spark's text reader, but its source provenance was only the runner's
pre-submit hashes and it relied on a line-framing preflight; the PR #37 review asked for the bytes
Spark consumes to be bound to the spec, which the run above does.

## Q1 dev month on Spark/YARN: February 2024

The course minimum for Q1 is a dev-month run (course_alignment.md). Every day of February 2024 is an
evaluation day (29 days, NY Bight), with the 28 days before it (2024-01-04..01-31) as baseline, the
same detector (`gs06-oracle-0.2`) and config (`00172a02a29e41bf`) as the pilot.

`scripts/q1_month.py` has three steps. `template` (laptop) freezes the month, region, thresholds and
detector version. `prepare` (Dataproc master) downloads each of the 57 days from NOAA, records its
SHA-256, checks its size against Content-Length, runs `zstd -t`, and cross-checks every day that is
also in an earlier validated spec (`--known`). These days were not fetched through the GS-02
ingest, so this is their provenance. `run_q1_spark_yarn.sh` then uploads them to a new HDFS root and
submits the job. The job reads in two passes over the same files. Pass 1 finds the focal vessels
(a core-box position on any evaluation day) and broadcasts them. Pass 2 keeps focal and margin
receipts on evaluation days and margin receipts only on baseline days
(`q1_pilot.load_receipts_window`, the oracle's rule). Every task hashes the bytes it parses, and the
job requires those hashes to equal the spec before detection and again after output. `report`
(laptop) needs two pieces of evidence: a saved `yarn application -status` (`--application-status`)
and the earlier one-day pilot run (`--pilot-run`). Without either, the result is `incomplete` (exit 3)
and nothing is written, even if every check that did run passed. With both, it passes only if all
17 checks hold. 13 are the pilot comparator's checks that apply without a
month-long oracle: same spec, detector, config and snapshot; consumed bytes equal to the spec before
and after; HDFS inputs; runner record consistent; known days cross-checked; event total and status
table recomputed from the events; every event bound to this config and snapshot; all 29 days
evaluated. The other 4 are: the run was a YARN application (`master` is `yarn`, the application ID is
well formed and is the one application in the runner's log; a `local[2]` run, a malformed ID, or an ID
missing from the log fails); a saved `yarn application -status` names the same application as
FINISHED / SUCCEEDED; every event lands in exactly one accounting bucket (below); and the one-day
pilot is reproduced (below).

Tests: `tests/test_q1_month.py` (18: template, prepare, each report check failing on its own, the
execution-mode, YARN-status and accounting checks, the receipt, and the pilot-day check, including a
changed, missing or unexplained gap); `tests/test_q1_spark_input.py`
(`TestSeveralEvaluationDays`: Spark equals the oracle over several evaluation days, and a month-style
job equals `coverage_gaps.detect`).

**Cluster result (2026-12-10 UTC, `application_1788279331828_15797`, Spark 3.5.3 on YARN):** 4
executors x 1 core x 2 GiB, 57 input partitions, 64 shuffle partitions. `yarn application -status`
(saved on the master 2026-12-11 05:51 UTC): FINISHED / SUCCEEDED, 2,123 s wall, 26,085,200 MB-seconds,
8,488 vcore-seconds. (The application name still read "pilot on raw days"; the job now names the number
of evaluation days.) 425,692,758 rows read from
HDFS; every consumed hash equals the spec before and after the run; 17,010,876 receipts kept; 953 focal
vessels; 15,808 events (3,503 final `supported`, 245 final `coverage_drop`, 11,149 final `unknown`,
911 censored). Time: 1,272 s to read, hash, parse and select (Python parsing in 57 non-splittable
tasks), 847 s to detect and write. All 17 report checks pass and the report status is `passed`.

**Every event accounted for.** The 15,808 events fall into exactly one bucket each: **4,593
counted** (final, event date in February, both endpoints in the core box, the pilot's rule); 3,491
February finals with an endpoint outside the core; 563 censored on February days; and 6,813 finals and
348 censored on the January baseline days. The baseline-day events come from vessels heard near the
region before the month; the same window produces them, but they are not month results.

In the study, the **4,593 counted gaps** on all 29 days (85 to 206 a day) are **3,474 `supported`, 47
`coverage_drop` and 1,072 `unknown` (23.3% of the 4,593, not of all events)**. Reasons for `unknown` (a gap can have several):
`long_gap` 789, `sparse_peers` 253, `endpoints_far_apart` 40, `zero_baseline` 1. Distinct vessels:
285 with a `supported` gap, 11 with a `coverage_drop` gap, 268 with an `unknown` one. Median
duration: `supported` 466 min, `coverage_drop` 306 min, `unknown` 2,697 min (mostly `long_gap`).

**Pilot day reproduced.** 2024-02-05 is both the pilot day and a month day, from the same source
bytes (all 5 pilot days' hashes equal the month spec's). All 94 gaps the pilot counted there
reappear in the month run with identical endpoints, class, evidence and geometry. The month run
counts 78 more on that day (172 in all: 138 `supported`, 34 `unknown`). Every one of them started on
Feb 5 and ended after the pilot's window end (2024-02-06 00:00 UTC; the check enforces that bound, not
a same-day end): 58 ended on Feb 6, 15 on Feb 7-10 and 5 later, the last on Feb 22. 70 were
right-censored in the pilot, and 8 started less than 60 minutes before its end, so the pilot had no
event for them. None is unexplained.

**What is checkable and what is runner-reported.** The exact spec is committed
([q1_month_spec_2024-02.json](q1_month_spec_2024-02.json); its SHA-256 is the run's `spec_sha256`):
anyone can re-download each NOAA day, compare its SHA-256 and size, and recompute the source snapshot.
The record's `receipt` lists each day's hash, bytes and read/kept row counts. The application ID,
master, executors, timings, per-day row counts and the YARN status come from the job, the runner and the
master; this repository cannot re-execute the run, so they are runner-reported.

**Not capacity evidence (GS-13): an unapproved historical experiment.** GS-13 is not approved, and
no month-scale quota, replication or headroom budget was approved before this run. Measured on 2026-12-11 05:51 UTC: the month's HDFS root
holds 11.0 G at replication 1; the user directory holds 13.9 G of a 500 G space quota (486.1 G left);
the master's working copy is 11 G. These readings were taken by the author on the master and are
author-reported, not independently inspectable. They record what one run used; they are not an approved
budget, and say nothing about annual feasibility. No month-scale run will be repeated until a dated
quota/replication/headroom decision and an explicit PO authorization are recorded.

Limits: one region and one month; not GS-13 capacity evidence. There is no single-node oracle over the whole month, so
correctness rests on the pilot-day oracle parity, the synthetic multi-day parity tests and the
reproduced pilot day. Python parsing of non-splittable files dominates the time, and this is one run
on 4 executors, not a scaling measurement. `supported` means peers were heard around both
endpoints while the vessel was silent; it does not mean intent. Record (aggregate, no vessel
identifiers): [q1_month_run.json](q1_month_run.json); events stay on HDFS and in the git-ignored run
directory.

## Coverage grid (Hadoop MapReduce and Spark)

A reference primitive, not a coverage verdict: distinct MMSIs heard with a valid position per
`coverage_grid_cell_deg` lat/lon cell (0.1 deg, a provisional demo parameter; cell =
floor(value / size) in exact decimal arithmetic on the coordinate text, so 40.8 -> 408 and
-74.05 -> -741) and
`coverage_bin_minutes` bin. Row rules are the GS-05 adapter's (17 fields, valid MMSI and
timestamp on the file's own day, both coordinates valid); a test checks every fixture row against
`lake.bronze.adapt_row`. Code: `ghost_ships.detectors.coverage_grid` (shared rules and oracle).

Line framing: Hadoop's TextInputFormat and Spark's text reader split on every newline, but GS-05's
CSV reader accepts a quoted field containing a newline. The oracle therefore reads logical CSV
records with the GS-05 reader (it does not share the line-split assumption), and both run scripts
refuse a day in which any record spans several lines (`require_line_framed`, on the cluster before
anything is uploaded). The local runner (`coverage_grid_local.run`) enforces the same precondition
itself, so no entry point depends on a caller's pre-flight (PR #32 follow-up). Grid TSVs are read strictly: a duplicate, malformed or non-positive row fails.

| Implementation | How | Files |
|---|---|---|
| Hadoop Streaming, job 1 | mapper keys each kept row by (cell_lat, cell_lon, bin, mmsi), all four fields as the key; combiner = reducer = keep one copy | `jobs/coverage_grid/dedup_*.py` |
| Hadoop Streaming, job 2 | mapper emits (cell, bin, 1); combiner = reducer = sum, so the result is distinct vessels | `jobs/coverage_grid/count_*.py` |
| Spark | rows tagged with `input_file_name()`, shared rules on executors, `groupBy(cell, bin).agg(countDistinct(mmsi))` | `coverage_grid_spark.py` |

The mapper takes the source day from the file name Hadoop exports (`mapreduce_map_input_file`)
and refuses to run without it; row outcomes are Hadoop counters. Hadoop reads `.csv.zst` through
its zstd codec (as in the GS-13 probe); a `.zst` file is not splittable, so one map task per day.

Evidence: `tests/test_coverage_grid.py` runs the real scripts through
`coverage_grid_local` (several input splits, combiners, several reducers, byte-sorted shuffle):
hand-counted fixture, 1/4/7 splits x 1/3/5 reducers with and without combiners, two source days,
the shipped-ZIP task layout Hadoop uses, fail-closed config, exact decimal cell edges (40.8, 0.3,
negatives, exponent text), a multi-line record (kept by the oracle, lost by line readers, refused by
the framing check) and strict grid reading (duplicate keys, bad rows). Four deliberate bugs (no dedup,
dropped source-day rule, truncation instead of floor, ignoring combined counts) each fail the
tests. `tests/test_coverage_grid_spark.py` requires MapReduce = Spark = oracle exactly, including
row-outcome counts. Real day: `scripts/coverage_grid_parity.py --date 2024-02-05`; cluster:
`scripts/run_coverage_grid_hadoop.sh`.

**Real-day result (2026-12-05, 2024-02-05, SHA-256 a613ea43..., after the PR #32 review fixes):**
the day is line-framed (7,822,963 physical lines = 7,822,963 CSV records, 0 multi-line); 7,822,962
rows, all keyed; the oracle, the Hadoop Streaming scripts (8 input splits, combiners, 4 reducers),
Spark (local[2]) and the YARN run below produced the same 217,707 cell-bins over 14,468 cells, with
0 missing, 0 extra and 0 count differences, and identical row-outcome counts. 1,187,137
vessel-cell-bins; at most 351 distinct vessels in one cell-bin. Times on a laptop: oracle 59.4 s,
local MapReduce runner 80.0 s, Spark 67.7 s. Spark used 2 local cores: with every core, macOS ran
out of JVM-to-Python socket buffers on a full day. Record: [coverage_grid_parity.json](coverage_grid_parity.json).

**Cluster result (2026-12-05 UTC, NYU Dataproc, Hadoop 3.3.6 streaming):** the day was downloaded on
the master, SHA-256-checked locally, framing-checked with the GS-05 reader, uploaded to a new HDFS
root and checked again after read-back, then processed by `application_1788279331828_14150` (job 1:
one map task, since .zst is not splittable; 7,822,963 input records; combiner 7,822,962 -> 1,473,411
records; 1,187,137 reduce groups and output records) and `application_1788279331828_14154` (job 2:
6 map tasks, 217,707 reduce groups), both completed successfully. The fetched grid (SHA-256
50296c49..., matched after copy) is identical cell for cell to the oracle, the local MapReduce run
and Spark. These IDs and counts are as recorded by the run script; the raw day and the HDFS output
remain under the author's NYU account, not in the repository.

Earlier runs, kept in the record: `_13948`/`_13949` (2026-12-04) matched the oracle under the old
binary-float cell rule (217,710 cell-bins) and is superseded by the exact-decimal cells.

The first cluster run was wrong and is kept as evidence (`_13940`/`_13941`): Hadoop Streaming
re-splits COMBINER output into key and value with `stream.num.reduce.output.key.fields`, default 1,
so job 1 grouped by `cell_lat` alone (823 reduce groups), duplicates survived and the grid had
297,617 cell-bins. The parity check caught it. Fix: set the reduce-output key fields equal to the map
key fields (4, then 3). The local runner now reproduces this Hadoop behaviour (sort by key only,
combiner output re-split), and a test shows the default setting gives the wrong grid. Records:
[coverage_grid_yarn_runs.json](coverage_grid_yarn_runs.json).

## Injected-omission controls on real traffic

Detector-correctness tests on the real pilot traffic (PLAN.md T1 step 6): take a vessel that was
reporting densely in the core region on the evaluation day, delete every one of its receipts
strictly inside a chosen window (its last report before and first report after stay), and check
what the detector makes of the silence. These measure recovery and classification of *injected*
omissions only; they are not recall of deliberate AIS disabling and not real-world precision.

Code: `ghost_ships.detectors.q1_controls`; runner `scripts/q1_injected_controls.py`; tests
`tests/test_q1_controls.py` (stdlib). Selection: one window per vessel, both endpoints positioned,
unconflicted and inside the core box, first report more than 90 minutes after the start (at most
10 minutes beyond), every original spacing inside at most 10 minutes (so no gap existed there) and
at least 5 heard points removed; *near* cases have endpoints within the 10 km separation limit,
*far* cases beyond it; far cases are drawn first and a vessel is never used twice; seeded (6513).
`--near 30 --far 10` are required counts, not ceilings: the record keeps the vessels scanned and,
per kind, the eligible windows and vessels, the selected cases and the excluded ones (vessel already
used for the other kind, or over the target). Each near case runs four controls, each far case one:

| Control | What is removed or withheld | Expected |
|---|---|---|
| `focal_only` | the vessel's receipts inside the window | gap recovered with exactly the injected endpoints; class and reasons equal the reference prediction |
| `local_outage` | also every other receipt within 10 km of either endpoint inside the window | never `supported`; class and reasons equal the reference prediction |
| `missing_day` | as `focal_only`, with the evaluation day not an available source | `unknown`, `ingestion_hole` |
| `no_baseline` | as `focal_only`, plus every nearby receipt on the baseline days | `unknown`, `zero_baseline` |
| `far_endpoints` | the moving vessel's receipts inside the window | `unknown`, `endpoints_far_apart` |

Each case runs on the vessel's receipts plus the receipts within the coverage radius of the
injected endpoints, through the oracle's own functions; the injected gap is then classified again
against a peer index of all loaded receipts and must give the identical status and evidence.

**Reference prediction.** `q1_controls.reference_coverage` restates the coverage rule plainly and
independently of the detector: it shares only the parsed thresholds and `haversine_m`, not
`_PeerIndex`, the bin and baseline helpers or `decide_coverage`. Straight from the control's
receipts it counts, per 15-minute bin of the silence, the distinct other vessels heard inside the
silence within 10 km of each endpoint (keeping the smaller count), does the same for the silence
shifted back 1-4 whole weeks, and predicts `supported`, `coverage_drop` or `unknown` with reasons.
A near case whose `focal_only` prediction is `supported` is *adequately covered*; every other case
(for example `unknown` with `sparse_peers`) stays in the run and is reported with its predicted
reasons, which the detector must match too.

**Acceptance** (`q1_controls.verdict`): `passed` needs the full requested selection, every control
met for every case, every subset check identical, and a positive contrast: at least one adequately
covered case, and every adequately covered case `supported` under `focal_only` and `coverage_drop`
under `local_outage`. A selection short of the request is `incomplete` (exit 3), never a pass;
anything else wrong is `failed` (exit 1); the record is written only for `passed`. Tests show that a
detector answering `unknown` for everything, or `supported` for everything, fails; that a run with
no adequately covered case fails even when each control behaves; and that a short selection is
`incomplete` even when everything that ran was correct.

**Result (2026-12-10, oracle run `run-20261128T165328Z`, 1,211,646 receipts, sources re-verified):**
verdict `passed`. Selection complete: 30 of 30 near and 10 of 10 far cases (704 vessels scanned;
332 eligible for a near window and 145 for a far one; 9 near-eligible vessels already used as far
cases, the rest over the target). 40/40 subset checks identical.

- `focal_only`: 30/30 gaps recovered with exactly the injected endpoints and 30/30 equal to the
  reference prediction: 28 `supported` (adequately covered), 2 `unknown` with `sparse_peers`
  (too few bins with 5 distinct peers; predicted so by the reference as well).
- `local_outage`: 30/30 `coverage_drop`, equal to the reference; none `supported`.
- Contrast: all 28 adequately covered cases went `supported` -> `coverage_drop` when their
  neighbourhood went quiet too.
- `missing_day`: 30/30 `unknown` with `ingestion_hole`.
- `no_baseline`: 30/30 `unknown` with `zero_baseline`.
- `far_endpoints`: 10/10 `unknown` with `endpoints_far_apart` (one also `zero_baseline`).

So on this day and region the detector calls an injected focal-only silence `supported` only when
peers were heard around both endpoints, and never when the neighbourhood was silent, the day was
unavailable, the baseline was empty or the endpoints were far apart. Limits: one evaluation day and
one busy region; densely reporting vessels and a fixed 90-minute window only; injected silences
are clean removals, unlike real outages. Record (aggregate, no vessel identifiers):
[q1_injected_controls.json](q1_injected_controls.json); per-case rows stay in the git-ignored run
directory.

## Reading the GS-05 lake (fixtures and one real published day)

`src/ghost_ships/detectors/q1_silver_input.py` reads Q1's input from GS-05 `silver/heard_at` rows
instead of the raw daily files. Q1 needs only that table: it holds every usable receipt, with a
position only when both coordinates are valid, so it gives the focal vessels' full heard timelines
and the peers' positions (`silver/positions` is its positioned subset). The selection rule is the
raw-file loader's, unchanged: focal = a valid position in the core box on any evaluation day;
evaluation days keep every focal receipt plus positioned margin receipts; baseline days keep margin
receipts only. `receipts_from_heard_at` returns `coverage_gaps.Receipt` objects for the oracle;
`receipts_df_from_heard_at` returns the `mmsi, t, lat, lon` DataFrame `detect_spark` takes. Both
also return the per-day source SHA-256, so `source_snapshot` and event IDs are those of the
raw-file path for the same bytes.

Every row of every requested day is checked before any receipt is selected, and one violation
fails the whole read: exactly the 15 frozen heard_at fields (the Spark reader also requires the
exact column names, order and types of `lake.silver_day`, which a test pins); nine-digit MMSI;
whole-second UTC time on the row's own `date`, `source_date` and `source_file`; lowercase SHA-256
`source_sha256`, `source_row_key` and `source_snapshot`; the frozen `schema_version`; typed
`qc_flags`, `same_time_conflict` and `duplicate_multiplicity >= 1`; coordinates both present
(finite, in range) or both null and agreeing with `has_valid_position`; one source digest per day;
one `source_snapshot` for the whole read; exactly the requested days (an empty day is refused). In
Spark every condition is null-safe: a null in any checked field is a violation, and a row with a
null `date` is checked by its event time. The Python reader is for fixtures and bounded windows and
refuses more than a caller-given `max_rows`. These are shape and consistency checks on the rows
given: they do not authenticate the source archive, recompute row keys, or show that a persisted
table is published, complete or selected (GS-05 acceptance).

`tests/test_q1_silver_input.py` builds the silver rows with GS-05's own code (`bronze.iter_evidence`
then `views.project_evidence`) from the same synthetic daily files the raw-file loader reads, and
requires the same receipt multiset and identical events from `coverage_gaps.detect`, including
unusable positions, exact duplicates, same-second conflicts, multi-line quoted fields and
leading-zero MMSIs. The Spark reader must give the same receipts, source digests and
`detect_spark` events and ignore unrequested days. Each violation is tested on a row that is kept
and on one that selection drops, including the cases raised in review of PR #59 (a forged row key or
schema version, a second snapshot on the same or another day, a one-row Spark frame with a forged
file name, upper-case digest and longitude 181, null `source_date`). 20 planted bugs in the reader
(9 Python, 11 Spark: each removed check, nulls passing in Spark, a wrong focal box, margin or core
expression, focal kept on baseline days) are each caught.

Where the two inputs differ, silver is stricter, and the test pins each case:

| Case | Raw-file loader | Silver reader |
|---|---|---|
| Coordinate text Python's `float` accepts but GS-02 calls malformed (`" 40.5"`, `"4_0.5"`) | positioned receipt | receipt without a position |
| Vessel in the core only on a row with an invalid time or a time outside the file's day | focal (its other receipts kept) | not focal |

On the real pilot and February days, invalid and outside-day times were 0, so the second case did
not occur there; the first has not been measured on real files. Rows of the wrong width (used by
the raw loader if they reach the latitude column) cannot occur in a validated day, because GS-02
rejects the whole day.

**One real published day (2024-01-02).** `scripts/q1_silver_real_check.py` ran on YARN
(`application_1788279331828_16489`, 4 executors, Spark 3.5.3; `yarn application -status`:
FINISHED / SUCCEEDED, saved in `docs/q1_silver_real_check_2024-01-02_yarn_status.txt`). It read a
read-only copy of the reviewed GS-05 generation (`silver-lake-reviewed-2024-01-02`, snapshot
`99d28685…`, shared by its owner; checksums equal to the selected generation) with the Spark reader,
and the same day's NOAA file (SHA-256 `43bf674d…`, 198,321,651 bytes consumed) with the raw-file
Spark loader the pilot and February runs used, as one New York Bight evaluation day with no baseline:

| Check | Result |
|---|---|
| heard_at rows through the reader's contract checks | 7,292,731 of 7,292,731, no violation |
| Raw rows read (invalid MMSI / time / outside day) | 7,292,731 (0 / 0 / 0) |
| Receipts kept: silver / raw | 281,634 / 281,634 |
| Receipts only in silver / only in raw | 0 / 0 |
| Focal vessels: silver / raw | 416 / 416 |
| Source digest and snapshot equal the declared values | yes |

So on real published rows the reader hands the detector exactly the raw path's input, and neither
documented difference occurred on this day. Time: 47.7 s to read, check and select silver, 78.5 s
for the raw path, 3.7 s to compare. Record: `docs/q1_silver_real_check_2024-01-02.json` (aggregate
only, no vessel identifiers); `tests/test_q1_silver_real_check.py` covers the script on fixtures
(pass, documented-difference and receipt-difference reports, wrong declared digest or snapshot,
contract violation).

Not done: one day and one region, with no detection run (one day with no baseline gives only
`unknown`). A Q1 run from the lake needs a published silver window of 29 evaluation plus 28
baseline days, which does not exist yet.

## Not done

Spark run on the GS-05 lake (reader drafted and fixture-tested above; no persisted window to read yet), more regions and months on YARN (February 2024 in NY
Bight is done), a scaling measurement (executors, splittable input), and injected controls on other
days, regions, window lengths and sparser vessels.
