# Ghost Ships

**Current status: reviewed plan + partial Python skeleton, not an operational pipeline.**
Goal: study coverage-qualified AIS gaps, sustained close pairs, and position/identity
inconsistencies in the published MarineCadastre 2024 dataset. Findings are candidates
for review, not proof of wrongdoing. Source limitations are documented in the plan.

## Start here

- [Execution plan](PLAN.md) — architecture, detector logic, evaluation, scope and milestones.
- [Review findings](docs/plan_review.md) — loopholes, corrections, remaining blockers.
- [Execution board](docs/execution_board.md) — role ownership, dependencies and acceptance tests.
- [Course alignment](docs/course_alignment.md) — per-member question ownership, minimum
  gradeable units, course-technology coverage, report skeleton, demo slots, submission checklist.
  Grading weights/objectives are now supplied; technology mandates and submission logistics
  still need confirmation (GS-16). [Tool-to-objective map](docs/technology_alignment.md).
- [Source/field contract](docs/data_dictionary.md) and [threshold hypotheses](docs/thresholds.md).
- `docs/repo_snapshot.json` / `docs/sources.json` — dated source and repository evidence.

## Working local check (no Java, cluster, API credentials or pip install)

```bash
make test
```

Tests cover small pure-Python helpers and scaffold safety guards, **not detector accuracy,
Spark execution, streaming parity, annual ingestion, Kafka, Mongo or the dashboard**.

Optional development dependency installation: `make setup` (creates `.venv`). This does
not provision Java/HDFS/Kafka or supply an environment lock. A tested cluster-compatible
version matrix and lock are GS-01 prerequisites. `make explore` opens script placeholders
in Jupyter only after optional dependencies are installed; those files are not analyses.

## Not implemented yet

`make sample`, batch and streaming jobs, dashboard, coverage qualification, GFW matching,
and gold publishing are intentional fail-fast entrypoints. A separate working pilot CLI
is available below; GS-02 remains open for integrated decoder/header validation.

`docker-compose.yml` is an **unverified design example** behind an `unverified` profile,
not a supported quickstart. No Docker runtime was available during this review. Do not
expose Kafka/Mongo publicly or infer that the Spark shell starts Jupyter on port 8888.
HDFS setup is opt-in, requires a working CLI and existing sample, and propagates failures.

## Layout

`configs/` design tunables; `src/ghost_ships/` helpers and explicit unavailable interfaces;
`jobs/` batch/replay entrypoints; `scripts/` setup stubs; `tests/` local safeguards;
`notebooks/` analysis task notes; `dashboard/` fail-fast placeholder; `data/` ignored lake.

Private repository: `shaahid-ahmed/ghost-ships`. All current issues are temporarily assigned
 to product owner Shaahid. Three pilot days have been downloaded locally (ignored by git).
A 100-row synthetic Spark-on-YARN/HDFS smoke job has succeeded on NYU Dataproc.
[Verified environment and SSH instructions](docs/nyu_environment.md).
No AIS cluster analysis, full-year computation or project-managed containers/services have started.

## Working ingestion pilot (GS-02, still in progress)

```bash
python3 scripts/ingest.py --plan 2024-01-01 2024-01-02 2024-01-03
python3 scripts/ingest.py --fetch 2024-01-01 2024-01-02 2024-01-03 --budget-gib 1
zstd -t data/raw/ais-2024-01-01.csv.zst data/raw/ais-2024-01-02.csv.zst data/raw/ais-2024-01-03.csv.zst
python3 scripts/ingest.py --reconcile 2024-01-01 2024-01-02 2024-01-03
```

The stdlib CLI budgets bytes, retries whole files, checks server lengths, records local
SHA-256 digests and preserves existing raw files. It is restartable at file granularity,
**not HTTP-range resumable**. `zstd -t` remains an explicit separate integrity gate; the
CLI does not yet integrate decompression/header validation. Reconciliation reads manifest
history rather than rehashing disk; re-run `--fetch` to revalidate existing sizes/hashes.
The existing `make sample` fail-fast stub is deliberately unchanged until these gaps close.

Measured pilot and next work: [session progress](docs/implementation_progress.md).
U0 synthetic review UI: `make ui`; U1 real-data map is not yet implemented.
