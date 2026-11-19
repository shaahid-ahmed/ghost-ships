# Ghost Ships

**Evidence-preserving AIS anomaly analysis with Apache Spark and Hadoop.**
CS-GY 6513 · Big Data · NYU · Fall 2026

We study coverage-qualified AIS gaps, sustained vessel proximity and position/identity
inconsistencies in the published MarineCadastre 2024 release. Findings are **candidates for
review—not proof of intent, illegal activity or physical transfers**.

> **Current stage: pilot ingestion + verified cluster smoke test.** This is not an operational
> annual-analysis pipeline. This README describes the branch you are viewing; work in a pending
> PR reaches `main` only after approval, required checks and merge.

## What works today

| Component | Verified result | Still missing |
|---|---|---|
| Source inventory | Metadata probe reached all 366 daily files; 83.69 GiB compressed | Full-year bodies have not been downloaded or validated |
| Pilot ingestion | January 1–3 downloaded, checksummed and separately decoded; 21,873,664 data rows | Integrated decoder/header validation, disk-aware reconciliation, concurrency/ETag protection and complete parse dispositions |
| NYU execution | SSH through IAP/OS Login; real Spark-on-YARN → HDFS Parquet → Spark roundtrip passed | Project package distribution/import checks, connector inventory and dependency lock |
| Review interface | U0 synthetic-fixture review page available | U1 real-data map and U2–U4 reviewer/replay views |
| Local quality checks | Pure-Python tests, document contracts and GitHub Actions | These do not establish detector accuracy or full-pipeline correctness |

No AIS detector analysis has run on the cluster. Coverage-qualified gap extraction,
close-pair analysis, identity evidence, streaming replay, GFW matching, evaluation and
full-year publication remain implementation work. See the
[execution board](docs/execution_board.md) and [measured progress](docs/implementation_progress.md).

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
| Spark DataFrames / SQL / windows | Cleaning, joins, gaps, position evidence and candidate extraction | Cluster smoke verified; AIS pipeline not implemented |
| HDFS + Parquet | Distributed typed lake | Tiny cluster write/read verified; AIS lake not built |
| Hadoop MapReduce | Focused distinct-peer aggregation with Spark parity | Planned; Hadoop runtime detected, no MapReduce job verified |
| Dask DataFrame | Bounded profiling/aggregation comparator | Recommended course-aligned demo; not installed/pinned/tested for this project |
| DuckDB | Serious single-machine SQL benchmark | Planned; not installed/pinned/tested for this project |
| Spark Structured Streaming | Historical replay, late data and checkpointed state | Planned; no live-feed claim |
| Python + zstd + manifests + CI | Pilot profiling, integrity checks and reproducibility | Working pilot; remaining integrity limitations listed above |

Kafka/Avro and MongoDB are optional unless a project-specific requirement or demonstrated
need justifies them. Vector search is deferred. We do not add tools merely to increase a
technology count. See the [class-objective mapping](docs/technology_alignment.md).

## Run local checks and the U0 interface

From the repository root, with Python 3 and Git available:

```bash
make test
make ui
```

`make test` runs the stdlib test suite without installing Spark or connecting to NYU.
`make ui` serves the synthetic review page at `http://localhost:8000/u0_review.html`;
stop it with Ctrl+C. Its examples are synthetic, not measured vessel findings.

Optional development dependencies: `make setup` creates `.venv` from `requirements.txt`.
This is not yet a locked reproducible environment and does not provision Java, Hadoop,
HDFS or Kafka. Do not install another PySpark over NYU's cluster runtime.

## Run the bounded ingestion pilot

Network access and sufficient local disk are required. Python handles downloads; the
separate `zstd -t` validation command requires the zstd CLI.

```bash
python3 scripts/ingest.py --plan 2024-01-01 2024-01-02 2024-01-03
python3 scripts/ingest.py --fetch 2024-01-01 2024-01-02 2024-01-03 --budget-gib 1
zstd -t data/raw/ais-2024-01-01.csv.zst data/raw/ais-2024-01-02.csv.zst data/raw/ais-2024-01-03.csv.zst
python3 scripts/ingest.py --reconcile 2024-01-01 2024-01-02 2024-01-03
```

The measured pilot occupies 594,421,628 compressed bytes. Downloads retry at **whole-file**
granularity, use atomic completion and record local SHA-256 digests. Existing files are
preserved; re-running `--fetch` checks server size and prior manifest hashes.
**HTTP-range resume is not implemented.** Reconciliation currently reads manifest history;
it is not proof that every historical successful file still exists unchanged on disk.
Raw files and local manifests stay out of Git. No annual download before the capacity gate.

`make sample`, `make batch-month`, `make stream` and `dashboard/app.py` remain intentional
fail-fast entrypoints. `make explore` opens analysis placeholders, not completed analyses.
`docker-compose.yml` is an unverified design example, not a supported runtime quickstart.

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

The real cluster verification used 100 synthetic integers, 2 partitions and one capped
executor. YARN application `application_1788279331828_8374` finished **SUCCEEDED**, with
count 100 and sum 4,950 after the HDFS/Parquet roundtrip. This proves basic execution—not
AIS correctness, scaling or full-year feasibility. JupyterHub linkage remains unverified.
[Environment/setup](docs/nyu_environment.md) · [Machine-readable evidence](docs/cluster_verification.json)

## Team and contribution workflow

| Person | GitHub | Intended lane |
|---|---|---|
| Shaahid — product owner | @shaahid-ahmed | Integration, scope and assignments |
| Aleena | @AleenaBoscoK | Q1: coverage-qualified gaps |
| Vidyarth | @vidnyu | Q2: close pairs and review UI |
| Vaishnavi | @vrathod07 | Q3: identity/position evidence |
| Seshank | @seshxnk14 | Q5: validation and scale |

Lanes are provisional. **All issues currently stay assigned to Shaahid** until he authorizes
reassignment. Technical lane ownership does not automatically change GitHub assignees.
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

Weights and learning objectives were supplied by the product owner. Project-specific tool
mandates, submission rules and deadline still require confirmation (GS-16). Each technology
claim needs real execution evidence; each research question needs an analysis artifact and
explicit limitations. Report actual contributions and assistance accurately.

## Documentation and layout

- [PLAN.md](PLAN.md): architecture, scientific contracts, milestones and execution gates.
- [Task board](docs/execution_board.md) / [task source](docs/tasks.json): scope, dependencies and acceptance.
- [Course alignment](docs/course_alignment.md) / [tool mapping](docs/technology_alignment.md): grading evidence.
- [UI ladder](docs/ui_plan.md): U0 synthetic → U1 pilot → U2 review → U3 replay → U4 final demo.
- [Data dictionary](docs/data_dictionary.md), [threshold hypotheses](docs/thresholds.md),
  [pilot profile](docs/pilot_profile.json) and [capacity worksheet](docs/capacity_worksheet.md).
- [Review findings](docs/plan_review.md), [source ledger](docs/sources.json) and
  [repository research snapshot](docs/repo_snapshot.json).

`src/ghost_ships/` holds core helpers and explicit unimplemented interfaces; `jobs/` batch/replay
entrypoints; `scripts/` ingestion/setup/verification; `tests/` local safeguards; `configs/` design
tunables; `dashboard/` U0 and future UI; `notebooks/` analysis notes; `data/` the ignored lake.
