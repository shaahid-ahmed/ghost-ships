# Big-data tooling and class-requirement mapping

## Authority and status

The product owner supplied the grading breakdown and five learning objectives on November
18, 2026. They total 435 points; weights are recorded in course_alignment.md. These do NOT
specify a minimum technology count or require Kafka, MongoDB, ChromaDB or an ML model.
Stack as decided and instructor-approved per GS-00 (2026-11-19), with GS-16 PO confirmation (2026-12-14): **Spark/HDFS is the required core**; **MapReduce and Dask parity demonstrators are kept optional** (not strictly mandated per detector; MapReduce is already demonstrated on YARN for the GS-06 coverage grid, and Dask remains an optional bounded comparator for GS-11); Kafka/Mongo/vector search are optional and disabled in config.

**Implemented now:** Python stdlib downloader/profiling, zstd CLI validation, SHA-256 manifests,
helper tests, GitHub Actions and synthetic U0 UI. A real Spark 3.5.3-on-YARN/HDFS roundtrip
now passed on 100 synthetic integers; see nyu_environment.md. Distributed AIS work on the cluster so far: the GS-13
raw-Parquet capacity probe (Spark), the GS-06 coverage grid (two Hadoop Streaming MapReduce
jobs on YARN, one source day, identical to Spark and the oracle) the GS-06 Q1 pilot on Spark/YARN
(5 raw days read from HDFS, all 2,640 events identical to the oracle; q1_coverage_gaps.md), and the
GS-06 Q1 dev month on Spark/YARN (February 2024, one region, 57 raw days read from HDFS; the pilot
day's gaps reproduced; runner-reported execution, not lake input or capacity evidence;
q1_month_run.json). No Dask,
streaming, MongoDB or Kafka analysis has run. Listing a package is not
execution evidence.

## Planned architecture

```
NOAA daily .csv.zst -> bounded validation/profiling -> immutable source files
   -> typed, evidence-preserving bronze Parquet -> silver tracks + heard_at + coverage
   -> Spark batch detectors -> versioned gold candidates -> review UI/report
                                  |
                         Structured Streaming replay

Same bounded Parquet population:
  Spark distinct-peer aggregation <-> Hadoop Streaming MapReduce <-> Dask DataFrame
  exact output parity, explicitly matched CPU/memory/input/materialization boundaries
```

HDFS is the planned cluster storage; local filesystem is the explicitly labelled pilot mode.
Partition/layout, executor memory, shuffle, skew, replication, spill and failure recovery must
be discussed with actual evidence, not just a technology diagram. H3 is a spatial indexing
helper, not a distributed engine; its covering correctness needs separate tests.

## Tool-to-objective matrix

| Tool | Project role | Course objective served | Required evidence / task |
|---|---|---|---|
| HDFS + Parquet | Distributed storage, typed date partitions and column-oriented lake | Big-data design principles; reproducibility | Real cluster read/write, replication/quota, bytes and selected-column scan; GS-01/05/13 |
| PySpark DataFrames/SQL + windows | Profiling, joins, per-vessel gaps, position evidence and spatial/time candidate extraction | Large-data algorithms; Spark; cleaning | Executed physical plan, conserved receipt/evidence rows, exact fixtures, skew/shuffle metrics; GS-05/06/07/08 |
| Hadoop Streaming MapReduce | Small two-job reference for distinct peer support per cell/time bin, matching Spark output | Explicit MapReduce coverage | Job 1 dedups (cell,bin,MMSI), job 2 counts distinct peers; physical Hadoop execution, reducer logs and exact parity; GS-01/06 |
| Dask DataFrame | Recommended bounded profiling/distinct-peer comparator; not a second full detector pipeline | Explicit Dask coverage; framework trade-offs | Same input and output as Spark, .compute/write completion, matched resources, repetitions and output equality; GS-11 |
| Spark Structured Streaming | Historical file replay of eligible detector logic | Big-data processing/platform design; batch vs stateful incremental processing | Watermark/late/idle/restart fixtures, batch parity and three separate delay metrics; GS-09 |
| Python profiling + evidence-preserving QC | Types, missing/sentinel rates, exact duplicate vs conflict handling | Profiling and cleaning | Before/after disposition table, every source row accounted for, bad-coordinate heard_at preserved; GS-02/05 |
| Git + pinned environment + manifests + CI | Recreate a run and audit its outputs | Computational reproducibility; source quality | Lock plus actual cluster versions, source hashes, config/run IDs, seeds, rerun instructions and tests; GS-01/10/15 |
| Review UI + exported figures | Explain candidates, evidence, unknowns and scale | Report/presentation; applicability | U0–U4 honest provenance, bounded real-data views, evidence-linked figures; GS-12/17 |

MapReduce peer counts are a reference primitive, NOT proof of receiver coverage for a missing
vessel. The gap detector still needs prior-only baselines, focal-exclusion and unknown states.
Dask must not compute independent per-partition per-vessel lag without handling boundaries.
Hadoop Streaming here means stdin/stdout map/reduce jobs, not real-time stream processing.

## Scope control

Core: Spark batch, HDFS/Parquet, profiling/QC, reproducibility; Structured Streaming answers
the existing Q4 proposal commitment. Recommended course demonstrators: small actual Hadoop
MapReduce and Dask jobs with parity, not three separate full implementations.

MongoDB: optional indexed event serving, only if the UI needs it. Kafka/Avro: optional broker
and encoding, not needed for a file replay demo. ChromaDB/vector search: deferred absent a
specific graded requirement and a demonstrated analytical need. DuckDB: retain the existing primary single-machine SQL baseline; add Dask only for the
bounded course-objective comparator. DuckDB is not a substitute for Dask objective coverage.

Dask/DuckDB are not yet declared in requirements.txt, installed, pinned or tested by this
change. GS-01 must add the chosen dependencies plus compatibility locks BEFORE implementing
those paths. Java/Hadoop/HDFS are system dependencies, not pip packages.

## Grading acceptance

- Technique/Execution (125): partition/boundary correctness, evidence-preserving cleaning,
  real detector output, qualified evaluation and fair scaling experiments.
- Technologies (125): logs, physical plans, counters, output parity and recovery for the tools
  actually used. A dependency list or Docker Compose file is not a demonstration.
- Report (125): one artifact per research question, labelled scope, uncertainty/unknowns,
  trade-offs, runtime/storage figures, limitations and reproducible methods.
- Innovation/Applicability (40): coverage-qualified abstention, explainable combined evidence
  and replay lifecycle. Do not equate novelty with an unsupported illegality claim.
- Code quality (20): modular contracts, tests/CI, pinned runtime, readable instructions and
  accurate provenance/contribution reporting.

## Primary framework references

- Spark SQL: https://spark.apache.org/docs/3.5.7/sql-programming-guide.html
- Structured Streaming: https://spark.apache.org/docs/3.5.7/structured-streaming-programming-guide.html
- Hadoop Streaming: https://hadoop.apache.org/docs/stable/hadoop-streaming/HadoopStreaming.html
- Dask DataFrame: https://docs.dask.org/en/stable/dataframe.html
- Dask best practices: https://docs.dask.org/en/stable/dataframe-best-practices.html

These links describe capabilities, not proof that this project has executed them. Runtime
version selection still depends on the actual class cluster; do not upgrade it silently.
