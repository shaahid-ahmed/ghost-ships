# Course alignment — CS-GY 6513 Big Data, Fall 2026

Purpose: make every graded unit traceable to an owner, an artifact and a gate, and make each
of the proposal's five questions answerable **even if the full-year run fails**. Technical
method stays in [`../PLAN.md`](../PLAN.md); this file is the grading-facing view.

## 1. Confirmed rubric and GS-16 inputs

Source: product owner supplied the grading breakdown (125/125/125/40/20) and objectives on 2026-11-18; deliverable (full runnable demo from deployed site), team size (5), and stack/signed scope confirmed by owner on 2026-11-19 (GS-00), with final project weight (35%) and technology-mandate confirmation recorded on 2026-12-14 (GS-16).

| Criterion | Points | Share of 435 |
|---|---:|---:|
| Technique/Execution | 125 | 28.74% |
| Technologies | 125 | 28.74% |
| Report (Analysis, presentation, execution) | 125 | 28.74% |
| Innovation/Applicability | 40 | 9.20% |
| Source code/code quality | 20 | 4.60% |

The three 125-point criteria are equally weighted. Technology count is not a stated grading
criterion: adding a broker or vector database does not automatically earn points.
See [technology/objective mapping](technology_alignment.md) for planned tools, current
implementation status and acceptance artifacts per objective.

Confirmed objectives: explain big-data/platform design principles; use/extend analytical
algorithms; use MapReduce, Apache Spark, Dask and other large-data frameworks; implement
profiling/cleaning; demonstrate computational reproducibility. The objective names these
frameworks without requiring every detector to use all of them (PO confirmed 2026-12-14):

| Input | Status | Why it changes the plan |
|---|---|---|
| Project weight in final grade | **confirmed: 35% of final course grade** | 435 points represent 35% of the overall CS-GY 6513 grade (confirmed 2026-12-14) |
| Required vs. optional technologies | **confirmed: Spark/HDFS core; MapReduce/Dask optional** | No strict per-component MapReduce/Spark/Dask mandate; MapReduce/Dask parity demos kept optional (see `technology_alignment.md`) |
| Team size rule | **confirmed: 5 (proposal)** | Team of 5 confirmed in proposal (handles: shaahid-ahmed, AleenaBoscoK, vidnyu, vrathod07, seshxnk14); instructor approved as stated 2026-11-19 |
| Deliverable formats and due dates | **confirmed: full runnable demo from deployed site** | Original Nov 29 target passed; final demo and report delivery coordinated with PO |
| Individual-contribution grading | **not specified by instructor (asked 2026-12-14)** | Using accurate per-member contribution statements and lane ownership in the report |
| Checkpoint/progress submissions | **not specified by instructor (asked 2026-12-14)** | Tracked via GitHub milestones and PR gates (M0–M4) |

Observed course topics (from local coursework file names only, `course_topics_snapshot.json`):
HDFS + Hadoop MapReduce (A1), Spark/pandas analytics (A2), PySpark UDFs, Bloom filters, joins
(midterm), MongoDB + ChromaDB (HW4). That indicates what the course taught; it does **not**
establish the project rubric.

## 2. The five proposal questions: owner, minimum gradeable unit, escalation

**MGU = minimum gradeable unit**: the smallest honest artifact that answers the member's
question. Build the MGU first, on the 3-day pilot or dev month; the full-year result is the
upgrade, not the prerequisite. A member is never left with nothing to present.

| # | Proposal question | Role / member (assign at GS-00) | MGU (pilot scale, due by M2) | Full answer (M3–M4) | Gate | Report section |
|---|---|---|---|---|---|---|
| Q1 | How many AIS gaps look intentional once receiver outages are removed? | T1 — ______ | Gap + coverage-qualification on the dev month with `supported` / `coverage_drop` / `unknown` counts and one worked example | Year-wide qualified-gap counts by region/class with uncertainty and censoring | GS-06 | 5.1 |
| Q2 | How often do two ships stop next to each other far from port, and where? | T2 — ______ | Close-pair candidates on the dev month, brute-force parity on a small window, map of candidates with port-context flags | Year-wide candidate encounters, spatial pattern, confound breakdown | GS-07, GS-12 | 5.2 |
| Q3 | How many vessel IDs jump impossibly, appear twice at once, or keep changing identity? | T3 — ______ | Implied-speed outliers + same-time conflict evidence on the dev month, with the AVID provenance limitation stated | Year-wide inconsistency rates; identity-churn reported as non-identifiable or provenance-qualified | GS-08 | 5.3 |
| Q4 | Can the same detectors run on a stream, and how fast is an alert? | T4 — ______ | File replay of a frozen slice: provisional/final gap lifecycle + positional checks, with the three delay metrics separated | Added state/restart/late-data results; Kafka+Avro only if required | GS-09 | 5.4 |
| Q5 | Do findings agree with an independent source, and where does Spark beat one machine? | T3 — ______ (GFW GS-04) + T5 — ______ (scale GS-10/11) | T3: GFW access/comparability report (even if BLOCKED); T5: DuckDB vs Spark on one dev-month workload and a small Dask parity demo | Eligible-subset agreement with both denominators; multi-size, multi-core scaling | GS-04, GS-10, GS-11 | 5.5, 6 |

Roster to map at kickoff: ak12486, vv2466, sn4272, vsr6010, sm13107. Each member owns one
question end-to-end (detector or study, its tests, its report section, its demo minutes) and
reviews one neighbour's gate. Cross-cutting ingestion/lake work is T4-integrated but split in
`tasks.json`, so no one's grade depends on another member finishing first.

## 3. Course-technology coverage: where each tool is genuinely needed

Rule: a technology appears because it solves a real problem here, and each has a one-slide
minimal demo so coverage is provable even if the component is later cut. Mark required/optional
after GS-16.

| Technology (course topic) | Where it earns its place | Minimal provable demo | If dropped |
|---|---|---|---|
| HDFS + Parquet | Immutable raw release, date-partitioned bronze/silver/gold on the cluster | `hdfs dfs -du -h` of the lake + a Parquet schema printout | Local FS run, stated as a scale limitation |
| Hadoop MapReduce | Coverage grid: two-stage job — distinct `(cell, 15-min bin, MMSI)`, then count vessels per bin | MapReduce output equal to the Spark version on the pilot (exact row diff) | Spark-only, with the parity note removed |
| Spark DataFrames / SQL | All cleaning, joins to reference layers, aggregation | Dev-month build log + physical plan for one join | Not droppable |
| Spark window functions | Per-MMSI ordered gaps and implied-speed pairs (`lag` over MMSI/time) | Gap extraction query + 10-row before/after sample | Not droppable |
| PySpark UDF | Geodesic distance/bearing where SQL expressions are insufficient; measure against the expression version | Timing table UDF vs built-in on the same rows | Keep built-ins only (preferred if faster) |
| Bloom filter (midterm topic) | Cheap membership prefilter: "MMSIs with any prior-window activity" and "already-published event IDs", to skip shuffles and re-publication | Measured false-positive rate vs. configured target + shuffle-bytes saved | Exact join, noting the cost |
| Spark Structured Streaming | Q4 replay with watermark, timers, checkpointed state | Alert lifecycle log with the three delay metrics | No Q4 answer — do not drop silently |
| Kafka + Avro | Only if the rubric requires a broker/serialization component; replaces the file source | Topic with Avro-encoded records feeding the same query | File replay, labelled as not a live feed |
| MongoDB (HW4 topic) | Event materialization for the map: geospatial query by bbox/time with a 2dsphere index | Idempotent upsert + read-back count equal to the gold manifest | Serve Parquet directly to the map |
| ChromaDB / vector store (HW4 topic) | **Optional triage only**: nearest-neighbour lookup over fixed-length movement-feature vectors to find tracks resembling an already-flagged one | k-NN result for one flagged vessel, with a written statement that similarity is not evidence | Cut first; it answers no proposal question |
| Dask DataFrame / single-machine comparison | Recommended course-aligned Q5 comparator: bounded profiling and distinct-peer aggregation on exactly the same Parquet/input population as Spark; DuckDB remains the primary serious single-machine SQL baseline in the existing benchmark plan | Materialized outputs exactly equal, worker/core/memory caps, cold/warm timings and spill; no cross-partition lag unless boundary state is handled | Spark-only timing cannot support a cross-engine speedup claim; instructor must confirm whether Dask is mandatory |

## 4. Effort follows the confirmed weights

Once GS-16 fills section 1, reallocate before M2 using this rule, and record the decision:

- **Report/analysis-weighted rubric** → freeze detectors at M2 as planned and spend M3–M4 on
  uncertainty, figures and writing; prefer three solid months over a rushed year only with
  explicit instructor approval (see PLAN section 8).
- **Technologies (125/435)** → prioritize genuine Spark/HDFS execution and small MapReduce
  and Dask parity demonstrations aligned to the named learning objective. Do not promote
  Kafka/Avro, MongoDB or a vector store merely to pad the stack. Their mandatory status
  requires instructor confirmation; ChromaDB is the first cut, not a default deliverable.
- **Scale/performance-weighted rubric** → prioritise GS-13/GS-14 (full-year execution) and
  GS-11 (multi-size, multi-core measurements) over the optional stream extensions.
- **Individual-contribution grading** → record who actually implemented/reviewed each artifact
  in the contribution ledger and report. Current PO instruction sets Git authorship to Shaahid;
  Git author alone is not evidence of who performed academic work. Never invent contributions
  or conceal assistance; confirm course AI/collaboration and contribution policies in GS-16.

## 5. Report skeleton (owners mirror section 2)

1. Problem, why AIS makes it a big-data problem, and **what we do not claim** — T4 + all
2. Data: source release, provenance limits (1-minute filtering, Alaska excluded, AVID identity
   corrections), reference layers, 366-day manifest — T1 (GS-03) + T4
3. Architecture and lake contracts; technology choices with the justification table — T4
4. Methods per detector, thresholds as hypotheses, abstention rules — T1/T2/T3
5. Results per question (5.1–5.5), each with counts, unknown fractions and intervals — question owners (5.1 T1, 5.2 T2, 5.3 T3, 5.4 T4, 5.5 T5+T3)
6. Scale study: engines, sizes, cores, failures — T5 (GS-11) + T1 (GS-14 full-year)
7. Validation and threats to validity: holdout review (T5 GS-10), GFW eligible subset (T3 GS-04), confounds — T5/T3
8. Limitations, what we would do next, and per-member contribution statement — all

## 6. Demo and presentation plan

Target 12–15 minutes unless the brief says otherwise; rehearse once against the clock.

| Slot | Minutes | Content | Owner |
|---|---|---|---|
| Hook + problem + claim limits | 2 | One real flagged example; "candidate, not conviction" | T4 |
| Architecture + lake + technologies | 2 | Diagram, partitioning, where each course tool runs | T4 |
| Q1 dark gaps | 2 | Gap with peer-coverage chart; an `unknown` case shown too | T1 |
| Q2 meetings | 2 | Pair track + duration + port-context flag on the map | T2 |
| Q3 identities | 2 | Jump arithmetic and a same-time conflict; AVID caveat | T3 |
| Q4 streaming | 2 | Live replay with provisional → final alert and delay metrics | T4 |
| Q5 trust + scale | 2–3 | GFW eligible-subset agreement (or the blocker) and the timing table | T5 |
| Close | 1 | Limitations and what we would do with another month | all |

Each member speaks to their own question. Record a backup video once the demo works; never
demo an unrun path live.

## 7. Submission checklist (verify, don't assume)

- [ ] Rubric (35% weight), deliverable format, and team-size rule recorded; individual grading and checkpoints noted as not specified by instructor (GS-16)
- [ ] Repository: README, PLAN, reproduce instructions, environment lock, tests passing
- [ ] 366-day manifest with per-day status, or an approved reduced scope stated as reduced
- [ ] Each question's results with counts, unknown fractions, intervals; no bare percentages
- [ ] Every technology claim in section 3 backed by its minimal demo artifact
- [ ] GFW attribution and third-party data terms respected; no redistributed data in the repo
- [ ] Accurate per-member contribution/assistance statement; Git author policy distinguished from actual academic contributions
- [ ] Backup demo recording; slides exported to PDF

## GS-16 confirmation (PO, 2026-12-14)

**Final project weight: 35% of grade.** No strict per-component technology requirements confirmed (no mandatory MapReduce/Spark/Dask per-detector rule). Deliverable: full runnable demo from deployed site. No rubric-conditional components need to be cut on the basis of technology mandates.
