# AGENTS.md — how automated agents work in this repository

Ghost Ships is a CS-GY 6513 (Fall 2026) research pipeline over published US AIS data. It
produces **candidate** anomaly events for human review. It never produces verdicts.

**Read before touching anything:** [`AGENT_RULES.md`](AGENT_RULES.md) (hard boundaries),
[`PLAN.md`](PLAN.md) (method and gates), [`docs/execution_board.md`](docs/execution_board.md)
(task ownership), [`docs/course_alignment.md`](docs/course_alignment.md) (who is graded on
what), [`docs/ui_plan.md`](docs/ui_plan.md) (the UI rung due with each milestone).

## Single source of truth: `docs/tasks.json`

Work is defined once, in [`docs/tasks.json`](docs/tasks.json). The board, `PLAN.md` milestones
and the GitHub issues are **renders** of it. Therefore:

- Changing scope, acceptance criteria, ownership or dependencies means editing `docs/tasks.json`
  **and** the board/PLAN text it feeds **and** the issue — in the same PR. Never one alone.
- Finishing or blocking a task means updating its issue *and* any PLAN/board statement that
  claimed otherwise, in the same PR. A plan sentence that contradicts reality is a bug.
- `make sync-check` shows issue drift (`scripts/sync_issues.py`, dry run — compares managed labels `task/role/blocked` and open/closed state);
  `python3 scripts/sync_issues.py --apply --reassign` reconciles GitHub to `docs/tasks.json` (edits title/body/labels/assignee and closes/reopens to match `tasks.json` `status`).
- `make test` fails if the board stops matching `docs/tasks.json`, if a milestone drops its UI
  rung, or if these agent docs lose the rule above. The guard is the point: stale docs break CI.
- Every milestone owes its UI rung (U0–U4). A milestone with no runnable interface is not done.
- **EVERY PR must update README.md content**, including docs-only, config, test and dependency
  PRs. Explain the actual changed status, usage, limits or contribution guidance. The required
  `stdlib-tests` job runs `scripts/check_readme_update.py` against the PR merge base; missing,
  empty, unchanged and whitespace-only READMEs fail. Reviewers still check semantic accuracy.
  Do not weaken or bypass this gate. README changes stay in the same PR as the work.

## People and lanes

| Person | GitHub | Role | Lane |
|---|---|---|---|
| Shaahid Ahmed Nadeem | @shaahid-ahmed | **Product owner** — assigns and reassigns all issues, final call on scope | integration / any |
| Aleena Bosco Kurumthottam | @AleenaBoscoK | contributor | T1 (Q1 gaps, refs, full-year) |
| Vidyarth Venkateswaran | @vidnyu | contributor | T2 (Q2 meetings + UI) |
| Vaishnavi Rathod | @vrathod07 | contributor | T3 (Q3 identities, GFW, report) |
| Seshank Mahadev | @seshxnk14 | contributor | T5 (Q5 trust + scale: evaluation, bench) |

Lane assignments were **activated 2026-11-19** after all handles joined and GS-01/02 completed. Issues are now assigned to their lane owners via `scripts/sync_issues.py` (`ASSIGNEES`). Vaishnavi (@vrathod07) is now a collaborator. Only the product owner changes assignment; an agent never reassigns work it was not asked to reassign.

## Working agreement for agents

1. **One issue, one branch, one PR.** Branch name `<lane>/<gs-id>-<slug>`, e.g.
   `t1/gs-06-coverage-gaps`. Reference the issue (`Closes #12`) in the PR body.
2. **Never push to `main`.** GitHub protection is enabled and read-back verified, including
   administrators: PR required, one approving review, up-to-date `stdlib-tests` success,
   stale approvals dismissed and review conversations resolved. Force pushes and deletion
   are disabled. See docs/main_branch_protection.json. Do not disable protection or use an
   admin bypass to land work. Repository administrators can change the settings; an agent
   must not. A PR authored by the PO requires an eligible teammate's approval.
3. **Stay in your lane.** If a task needs a file another lane owns, open an issue or comment
   on the existing one instead of editing across lanes. Shared files that always need the
   owner's review: `configs/config.yaml`, `src/ghost_ships/common/io.py`, `PLAN.md`.
4. **Thresholds live in config + docs, never in code.** Changing a number means editing
   `configs/config.yaml` *and* `docs/thresholds.md` in the same commit, with the rationale.
5. **Tests first for behaviour you claim.** Watch the test fail, then make it pass. Scaffold
   placeholders must fail loudly (nonzero exit), never print a fake success.
6. **Run the gate before asking for review:** `make test`. All of it must pass.
7. **Report honestly.** "Blocked", "unknown" and "not implemented" are acceptable results.
   Inventing numbers, labels, or output you did not actually produce is the one unforgivable
   failure here (see `AGENT_RULES.md`).
8. **Quota is per owner, not an account to borrow.** The PO chose a five-person,
   per-owner-shard plan for the approved 366 days; it is a plan, not GS-13 approval.
   Each member must authenticate as themselves, confirm their own live quota,
   authorize narrowly scoped cross-user read ACLs, and own only their immutable
   day partitions. Respect the shared filesystem's live free space as well as
   each 30%-reserved owner budget. Never use teammates' credentials or broad
   world ACLs; never start a bulk run or delete raw/old evidence to fit.
   Details and stop gates: `docs/capacity_worksheet.md`.

## Commands

```bash
make test     # pure-python unit + structural checks; no Java, cluster or network needed
make setup    # optional dev venv (.venv) — does not provision Spark/HDFS/Kafka
make sample   # NOT IMPLEMENTED (GS-02): exits nonzero by design
```

Batch/streaming entrypoints and `dashboard/app.py` remain fail-fast stubs. U0 static UI is
runnable via `make ui`. `scripts/ingest.py` supports the validated three-day pilot;
`make sample` is still an intentionally failing entrypoint, not a successful ingest path.
GS-05 is `completed`: #49 wrote and read back both silver branches on YARN for
2024-01-02 (7,292,731 rows each); #51 added row-level quarantine; #55 proved
selected-generation pointer swap and crash/recovery on real HDFS; #62 resolved
the 2024 source-value convention on four measured days (33.9M rows). Nonzero
structural quarantine remains fixture-only because those scanned days had no
malformed rows. This is one published, reviewed day, **not** a 366-day lake or
GS-13 capacity approval. Multi-host lock contention, stale-lock reclamation,
and streamed-byte immutability remain unproven operational obligations.
GS-07 consumes valid-only `silver/positions`; GS-06 uses `heard_at` receipts
including bad-coordinate positions. T2 derives the spatial cover (H3 or an equivalent; GS-07 uses an equivalent grid).
GS-14 January source prep: T4's `file_url(date)` and GS-05 manifest equality accept
only Dec 4–31 2023 as baseline context beyond 2024; `year_dates()` remains 2024-only.
The pinned 2023 listing and two bounded prefixes are not whole-file validation or
permission to download the 28-day baseline. T1 owns `q1_month.py`'s January template;
GS-14 capacity, owner consent, ACL and retention stop gates still apply.
See docs/implementation_progress.md for measured evidence, unfinished work and ownership.
Do not bypass a missing gate by making a stub print success.
GS-09 is `completed` (#85): the in-memory state, source-bound file driver,
durable checkpoint, bounded real one-day replay slice, exact eligible-batch
parity, the T4 alert-ID slice, the GS-06/T1 coverage/finalization seam (#79),
finalization metrics (#81) and a runnable end-to-end file-replay entrypoint
(`scripts/gs09_file_replay_seam_day.py`, receipt
`docs/gs09_file_replay_seam_run.json`) are merged. Provisional, retracted and
unknown transitions are **not** GS-06 final or censored events; replay clocks
are not sink-acknowledgement latency. `batch_alerts` recomputes the expected
alert set independently of the state machine and must stay equal to
`replay_day`. Completion claims one bounded partial-day subset with
`coverage_status=unknown`, not a full day, Spark/streaming or deployed replay,
nor sink-acknowledgement timing. GS-17/T2's deployed UI console
depends on GS-09; do not make GS-09 completion depend on GS-17 and create
a dependency cycle. Reject same-time or late unsupported evidence visibly.

## Verified cluster environment

NYU SSH and Spark-on-YARN/HDFS roundtrip verified: Spark 3.5.3, Scala 2.12.18,
Hadoop 3.3.6, Python 3.11.2, Java 11.0.30. See docs/nyu_environment.md and
cluster_verification.json for the real application ID, command, quota snapshot and limits.
Use the ignored .env.dataproc for connection metadata; never store credentials there.
GS-01 completed 2026-11-19 (packaging/locks/URI + executor imports verified on YARN; apps 1788279331828_8374/_8390). No full-year approval follows from a successful 100-row synthetic smoke job.

## Confirmed course alignment

Weights: Technique 125, Technologies 125, Report 125, Innovation 40, Code quality 20 (35% of final course grade, confirmed 2026-12-14).
Follow docs/technology_alignment.md: actual execution evidence, not tool count. Spark/HDFS
is the required core; small MapReduce/Dask parity demonstrators are kept optional (no strict
per-component MapReduce/Spark/Dask mandate). Deployed demo and team size (5) confirmed via GS-00;
original Nov 29 target passed and final delivery is coordinated with PO. Individual-contribution
grading and checkpoints were not specified by the instructor (asked 2026-12-14).
Do not add Kafka/Mongo/vector search solely to claim more technology coverage.

## Definition of done for a task issue

- Acceptance evidence named in the issue is produced and attached (output, test, or artifact).
- New behaviour has a test that was observed failing first.
- Docs updated when a contract, threshold or claim changed.
- `make test` green; PR opened, linked to the issue, reviewed by the lane owner or the PO.
- Anything unfinished stated explicitly in the PR body — no silent partials.

## Claim discipline (applies to code comments, docs, PRs and the report)

Say "candidate", "apparent", "unknown". An AIS gap is not proof of intentional disabling; two
vessels close together is not proof of a transfer; a duplicate identity is not proof of a
cloned hull; agreement with Global Fishing Watch is external agreement, not ground truth.
Credit GFW wherever its data appear.
