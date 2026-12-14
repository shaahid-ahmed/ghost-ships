# GS-11 preparation and remaining handoffs

Owner: Seshank (`seshxnk14`), T5. Issue: #12. Local fixture tooling is not a
completed scale study, a measured detector speedup, or annual capacity approval.

## Compare the engine receipts before interpreting timings

Run each engine in a fresh process with the same cores, engine-managed memory
setting and at least three repetitions, as described in README. Save each
stdout JSON to a fresh private path, retaining stderr separately. Then:

```bash
PYTHONPATH=src python -m ghost_ships.benchmark.comparison DUCKDB.json SPARK.json
```

The comparison requires one successful report per engine, identical input
hash/count, budgets, repetitions, workload set, SQL hashes, output hashes and
materialized counts. It validates every timing sample, warmup/first-execution
phase, and recomputes the reported medians/ranges. A failed, partial, mismatched
or nonfinite record returns `blocked` (exit 1) without any ratios. Original
files remain unchanged; the Python API retains both complete records even on
failure, while the CLI failure output contains only status/reason.

A successful result is explicitly `synthetic_comparison_only`. It retains the
original startup/setup/first/warmup/repetition timings and reports warm median
DuckDB/Spark ratios. These four-row workloads exercise distinct counts, lag
and pair joins, not the actual Q1/Q2/Q3 detectors. Consistency checks cannot
authenticate an externally supplied report; retain commands and raw logs.

Equal `memory_mb` values limit DuckDB-managed memory and the Spark driver heap,
not equivalent total resident memory. Disk caches are uncontrolled. First
execution is not a cold-I/O experiment. Driver lifetime peak RSS is not a
per-query measurement, and neither Python CPU nor RSS covers executor work.
Do not call these records a fair real-data speed comparison or scaling study.

## Integration enabled by upstream progress

Checked against upstream main `fb2d84b` on 2026-12-13:

- GS-05 is completed upstream. The bounded Parquet fixture generator consumes
  its producer schema; Arrow, DuckDB and Spark can compare every field and row
  (including duplicates) before timing real workloads. This synthetic file is
  schema-level interoperability evidence, not a valid published AIS snapshot.
- GS-06 is completed (#69), with raw-input reference/Spark paths and a merged silver reader. Its
  one-day silver check establishes receipt parity, not detector timing parity;
  the documented baseline/evaluation silver window is not available yet.
- GS-07 has a merged one-day bounded driver implementation. Spark loading does
  not make its Python contact search distributed. PRs #66/#68 and the GS-07 completion PR #70 have merged.
- GS-08 remains open; reference/full-day/split-censoring code has merged, with
  the Spark follow-up in #72. Its engine implementations/output contract must be
  reviewed before including identity workloads in a comparative study.

## Before issue completion

1. Select an authorized bounded development population, immutable source/config
   identities and detector versions with each owner. Use the exact same rows,
   filters, unknown/censored policy and full materialization in both engines.
2. Require exact output IDs and multiplicities, plus relevant values, against
   an independent reference. Equal output counts alone are insufficient.
3. Predeclare worker/core/memory caps and comparable timing boundaries. Record
   startup and I/O separately, warmup plus at least three repetitions, cache
   conditions, errors/timeouts, resource usage, shuffle and spill.
4. Measure fixed-input multiple-core scaling where allocations permit. Keep
   single-node and cluster environments explicit. Do not infer speedup from
   teammates' runs with different populations, algorithms or timing scopes.
5. Publish an honest timing/limitations table. A slower engine or failed capped
   workload is a valid result; synthetic fixture timings are not that table.

Keep this work in the GS-11 branch/PR. The existing local branch has been
fast-forwarded to upstream `fb2d84b`, preserving upstream README/status changes
and the uncommitted GS-11 work. No new commit was created. Check for further
upstream changes before publication. Run full `make test` and the
optional engine/Parquet profile before requesting review. Do not close GS-11
until its acceptance evidence and associated task/board/PLAN/issue updates are
ready together. GS-13 capacity approval is a separate decision.

## Actual GS-06 reference/Spark benchmark adapter

`ghost_ships.benchmark.q1` runs the merged GS-06 reference or local Spark
implementation over the same bounded receipt packet. Every warmup/repetition
materializes complete event dictionaries and compares their multiset against
an independently run Python reference, including evidence values, unknowns,
censored records and IDs. The reference is not independent of itself when
benchmarking Python; Spark comparisons exercise the separate implementation.

The private input JSON contains `population` (`synthetic` or `development`, never
`holdout`), `source_snapshot`, epoch-second `window_start`/`window_end`,
`available_days`, and `receipts` (`mmsi`, integer `t`, nullable `lat`/`lon`).
Input identity/provenance and actual source-day completeness must be verified
upstream; the runner records the supplied scope and hashes the exact packet and
receipt multiset without claiming to authenticate it. Caps bound bytes and rows.

```bash
PYTHONPATH=src python -m ghost_ships.benchmark.q1 python PRIVATE_PACKET.json \
  --config configs/config.yaml --max-rows APPROVED_CAP --max-bytes APPROVED_BYTES \
  --repetitions 3 --cores 1 --memory-mb 1024
# With the optional Java/Spark environment configured, run the same packet:
PYTHONPATH=src python -m ghost_ships.benchmark.q1 spark PRIVATE_PACKET.json \
  --config configs/config.yaml --max-rows APPROVED_CAP --max-bytes APPROVED_BYTES \
  --repetitions 3 --cores 1 --memory-mb 1024
```

Use a fresh process and fresh private output/log paths for each invocation.
Only explicitly capped local Spark sessions are accepted. Spark's requested
heap is checked, but total-process memory is not capped; the Python reference
uses one core and has no enforced memory cap. Reports say so. Source I/O is
outside the repeated timer; startup, input setup and oracle construction are
recorded separately. Oracle construction primes the Python path: these are
warm computational measurements, not cold-I/O or fair whole-process comparisons.
Driver CPU/lifetime RSS exclude executor/spill accounting. A failed parity check
records failure without timings and cannot claim `full_event_parity=true`.

This is Python-reference versus Spark, not a DuckDB implementation of the full
detector. Do not feed these receipts to `benchmark.comparison`, which accepts
only the separate four-row DuckDB/Spark SQL fixture format. Compare input,
configuration, source scope and full-output hashes before interpreting results.
The fixture checks at one/two Spark cores test this runner; they are not a
real-population scaling study. Real event/input files are absent locally; the
committed aggregate receipts cannot replace them. Request bounded development
receipt/position inputs from their owners before making research measurements.

## Actual GS-07 close-pairs benchmark adapter

`ghost_ships.benchmark.q2` runs the merged GS-07 Python-reference
(`close_pairs.extract_window`) over a bounded `Fix` packet (`population` in
`{"synthetic", "development"}`, never `holdout`). It checks full segment-multiset
repeatability (`self_consistency_parity=true`) and explicitly sets
`independent_oracle=false`: because GS-07 contact search is Python-only (no
distributed Spark implementation exists), this is a self-consistency check
rather than an independent-oracle comparison.

```bash
PYTHONPATH=src python -m ghost_ships.benchmark.q2 python PRIVATE_FIX_PACKET.json \
  --config configs/config.yaml --max-rows APPROVED_CAP --max-bytes APPROVED_BYTES \
  --repetitions 3 --cores 1 --memory-mb 1024
```

## Measured development-window timing and limitations table

All runs below executed on Darwin (macOS) over authorized bounded development
packets (no holdout data, no source I/O or cold-start in the repeated timer,
`memory_limit_enforced=false`, 3 warm repetitions after 1 warmup):

| Workload | Input | Engine & config | Output count & parity | Warmup (s) | Median (s) |
|---|---|---|---|---:|---:|
| Q1 (`benchmark.q1`, GS-06) | 1,211,646 receipts (`2024-02-05` pilot) | Python reference (`cores=1`) | 2,640 events (`full_event_parity=true`) | 51.786 | 52.106 |
| Q1 (`benchmark.q1`, GS-06) | 1,211,646 receipts (`2024-02-05` pilot) | Spark 3.5.3 `local[1]` (`2048m`) | 2,640 events (`full_event_parity=true`) | 46.101 | 43.193 |
| Q1 (`benchmark.q1`, GS-06) | 1,211,646 receipts (`2024-02-05` pilot) | Spark 3.5.3 `local[2]` (`2048m`) | 2,640 events (`full_event_parity=true`) | 15.259 | 12.421 |
| Q1 (`benchmark.q1`, GS-06) | 1,211,646 receipts (`2024-02-05` pilot) | Spark 3.5.3 `local[4]` (`2048m`) | 2,640 events (`full_event_parity=true`) | 21.325 | 14.798 |
| Q2 (`benchmark.q2`, GS-07) | 174,026 fixes (`2024-01-02` `ny_bight`) | Python reference (`cores=1`) | 19,168 segments (`self_consistency_parity=true`, `independent_oracle=false`) | 8.187 | 7.875 |
| Q3 (`benchmark.q3`, GS-08) | 299,993 rows (`2024-01-02` 00–01Z) | Python reference (`cores=1`) | 66 records (`self_consistency_parity=true`, `independent_oracle=false`) | 7.269 | 7.410 |

Limitations: single-node local measurements only (not a multi-host YARN scaling
study); `local[4]` is slightly slower than `local[2]` on 1.21M rows due to
local shuffle/task overhead; Q2 and Q3 check Python repeatability only.

### YARN cluster scaling (`nyu-dataproc-m`, 1,211,646 GS-06 receipts)

Read-only `spark-submit --master yarn --deploy-mode client` runs
(`--executor-cores 1 --executor-memory 1g --driver-memory 2g`, 1 warmup + 3
repetitions, `output_sha256` `0e19ffddd73844a406a72bcc15af6aaffa605484984e210863180df72f430b06`,
2,640 events):

| Executors | YARN application ID | Startup (s) | Input setup (s) | Warmup (s) | Median (s) |
|---:|---|---:|---:|---:|---:|
| 1 | `application_1788279331828_16679` | 6.939 | 15.073 | 91.084 | 87.393 |
| 2 | `application_1788279331828_16681` | 7.038 | 13.691 | 53.444 | 47.148 |
| 4 | `application_1788279331828_16683` | 7.139 | 13.609 | 34.019 | 25.232 |

## Actual GS-08 identity-evidence benchmark adapter

`ghost_ships.benchmark.q3` runs the merged GS-08 Python-reference
(`identity_evidence.check_identity_evidence`) over a bounded silver-position
packet (`population` in `{"synthetic", "development"}`, never `holdout`). It
checks full output repeatability (`self_consistency_parity=true`) and sets
`independent_oracle=false` (the Spark identity-evidence path is not wired into
this runner yet).

```bash
PYTHONPATH=src python -m ghost_ships.benchmark.q3 python PRIVATE_SILVER_PACKET.json \
  --config configs/config.yaml --max-rows APPROVED_CAP --max-bytes APPROVED_BYTES \
  --repetitions 3 --cores 1 --memory-mb 1024
```

## Coordinator refresh 2026-12-13

- Live `main` remains `fb2d84b636a16932438699bc7e3a27ae92c373c2`.
- Issue #12 remains open, assigned to `seshxnk14`, and is labeled planned with
  `blocked-by-dependency`.
- No open GS-11 PR or Seshank review request exists.
- PR #72 is GS-08 Spark at head `b3a999b910f5b7a2ce5725f944c190b93d63e3cf`;
  PR #73 is GS-08 silver reader at head
  `e0555690ffbfd96ae912a00470f853896033bc4f`. Both request Shaahid.
- Corrected targeted GS-11 benchmark suite: 23 tests passed, 3 optional skips.
- Full GS-11 `make test`: 871 tests passed, 71 optional skips.
- Gemini's GS-07 adapter is repeatability/self-consistency only:
  `independent_oracle=false`; it is not detector accuracy or a speedup result.
- No approved development receipt/position population was found.
- Existing uncommitted GS-11 files remain untouched. No commit, push, PR,
  issue update, review submission or cluster run was performed.
