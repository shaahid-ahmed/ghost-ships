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
  The Fall 2026 rubric is still unconfirmed: GS-16 must paste it in before effort is reallocated.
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
and gold publishing are intentional fail-fast entrypoints. A verified source listing is
not a downloader. See GS-02 for checksum/retry/decompression requirements.

`docker-compose.yml` is an **unverified design example** behind an `unverified` profile,
not a supported quickstart. No Docker runtime was available during this review. Do not
expose Kafka/Mongo publicly or infer that the Spark shell starts Jupyter on port 8888.
HDFS setup is opt-in, requires a working CLI and existing sample, and propagates failures.

## Layout

`configs/` design tunables; `src/ghost_ships/` helpers and explicit unavailable interfaces;
`jobs/` batch/replay entrypoints; `scripts/` setup stubs; `tests/` local safeguards;
`notebooks/` analysis task notes; `dashboard/` fail-fast placeholder; `data/` ignored lake.

No git repository, remote or GitHub project has been created. No bulk downloads,
containers, cloud services or full-year computation were started.
