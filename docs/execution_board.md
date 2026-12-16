# Execution board

Status (from `tasks.json`): **GS-00, GS-01, GS-02, GS-03, GS-04, GS-05, GS-06, GS-07, GS-08, GS-09, GS-11, GS-12, GS-13 and GS-16 completed; GS-17 in progress; remaining tasks planned**.
No task is closed merely because a pilot step worked; see [implementation progress](implementation_progress.md). T1–T5 are role labels, not assignments to particular people. GS-00 completed 2026-11-19: deadline 2026-11-29, 5-person team, stack/signed scope instructor-approved. The original M1 11-22 and M2 11-25 targets were missed; M3 11-27 remains unverified. See [PLAN §8](../PLAN.md) for the unsatisfied gates and scope rule.

GS-14 remains planned. The checker accepts February's 29 evaluation days.
The [capacity worksheet](capacity_worksheet.md#gs-14-pilot-releases-and-evidence)
tracks which pilot results were reported and the scope of each written run release.

Machine-readable source: `tasks.json`. Each row carries a testable exit condition. The
grading view — per-member question ownership, course-technology coverage, report and demo
slots — is in [course alignment](course_alignment.md); the per-iteration interface ladder
(U0 ships now, U4 is the demo build) is in [UI plan](ui_plan.md).

| ID | Owner | Task | Depends on | Acceptance evidence |
|---|---|---|---|---|
| GS-00 | T4 | Confirm scope, rubric, deadline and named owners | none | Team signs exact date/calendar, role map and course technology requirements. No silently reduced year; record approved scope changes. |
| GS-01 | T4 | Test and pin runtime/toolchain | GS-00 | On actual cluster run tiny Spark/HDFS job; record Java/Python/Spark/Scala/connectors, dependency lock and package distribution. Validate any retained Compose/Kafka path separately. Resolve all layer/checkpoint URIs from the selected root; clean executor imports must pass. |
| GS-02 | T5 | Implement verified source ingestion and pilot probe | GS-00 | Header/sentinels/UTC provenance frozen; 3 complete contiguous days checksummed and row reconciled; corrupt/truncated/retry fixtures pass; no oversized automatic local download. |
| GS-03 | T1 | Acquire reference context and terms | GS-00 | Version, CRS, footprint, license and attribution recorded for port/anchorage/coastline/EEZ layers; unknown anchorage coverage explicitly represented. |
| GS-04 | T3 | Probe GFW access and comparability | GS-00 | Tiny authenticated 2024 query, exact dataset/version, pagination and identity mapping checked; record missing gap-comparability variables and blockers without calling them negatives. |
| GS-05 | T4 | Build evidence-preserving lake and event contracts | GS-01, GS-02, GS-03 | QC/evidence branches conserve rows; tests cover exact duplicates vs conflicts, year/day carry state, config validation, stable IDs, atomic snapshot publish and crash/rerun recovery. A bad-coordinate receipt must not create silence. Schema adapters and provisional-alert/final-event ID late-merge behavior have fixtures. Authoritative sentinel/code-table verification carried from GS-02 as flags-only; GS-05 to implement row-level quarantine vs fail-closed design. Silver positions follow docs/silver_positions_contract.md: valid-position rows only, bad-coordinate receipts retained in heard_at, explicit conflict/multiplicity; The spatial cover (H3 or an equivalent) is derived in GS-07, not persisted by GS-05. |
| GS-06 | T1 | Implement coverage-qualified gap candidates | GS-05 | Prior-only baseline, unique peers excluding focal, endpoint locality, missing files and unknown states tested. Global-sort vs partitioned parity; injected omission controls pass. |
| GS-07 | T2 | Implement bounded close-pair extraction | GS-05 | Conservative spatial/time covering matches brute-force candidates; exact filters, contact-break and boundary state fixtures pass; dense buckets profiled without silent truncation. Consume the valid-position GS-05 handoff (docs/silver_positions_contract.md); derive H3 or an equivalent conservative cover, with brute-force parity, in GS-07; treat same-time conflicts/missing SOG as unknown rather than confident contacts, and preserve unknown port context. |
| GS-08 | T3 | Implement identity/position evidence checks | GS-05 | Duplicate/equal-time conflict/positive-dt speed paths separate; clock noise and persistent clones tested; provider-modified static identity limitations reported. |
| GS-09 | T4 | Implement replay state and clock semantics | GS-06, GS-08 | File replay has provisional/final/censored events, separate acquisition/processing/finalization metrics, idle/late/restart tests and exact eligible batch parity; no false live-feed claim. Future-only record changes cannot alter past alerts; provisional alert IDs map to canonical final IDs. |
| GS-10 | T5 | Build and freeze evaluation protocol | GS-04, GS-06, GS-07, GS-08 | Calibration/holdout split, seed and rubric frozen; identity-aware one-to-one GFW matcher tested; unrelated pairs, empty overlap, duplicate references and ambiguous mappings covered. GFW access blocker can be recorded without blocking other experiments. Predeclare minimum adjudicable count and interval-width/usefulness criteria before holdout; unset/all-unknown means BLOCKED for promotion. |
| GS-11 | T5 | Measure fair single-node and Spark baselines | GS-01, GS-06, GS-07, GS-08 | Identical inputs/outputs and resource caps; warmup plus >=3 repetitions; cold/warm separated; counts/event IDs exact; failures and resource usage recorded. Include fixed-input multiple-core scaling where allocations permit; fully materialize both engines before stopping timers. |
| GS-12 | T2 | Ship UI ladder U0-U1 (review console, pilot map) | GS-00 | U0 runnable via `make ui`: provenance banner, abstention filters, evidence+limits panel, honesty tests passing. U1 renders a real pilot snapshot: banner states scope, rendered count equals the manifest count, bounded query caps enforced. Follows the honesty requirements in docs/ui_plan.md. |
| GS-13 | T4 | Approve measured full-year capacity | GS-01, GS-02, GS-06, GS-07, GS-08 | Pilot worksheet covers retained replicated data, spill, conversion scratch, old/new snapshots, state and 30% reserved headroom; runtime range fits actual quota/deadline. |
| GS-14 | T1 | Execute and reconcile the full 2024 release | GS-10, GS-13 | All 366 expected days accounted for with checksum and detector completion manifests; missing days block full-year claim; boundary contexts/censoring recorded. |
| GS-15 | T3 | Finish holdout evaluation, demo and report | GS-09, GS-10, GS-11, GS-12, GS-14, GS-16, GS-17 | Two-reviewer holdout outcomes/uncertainty, GFW availability and eligible agreement, measured scaling, limitations and reproducible demo; unfulfilled proposal questions explicitly marked, not declared complete. Report sections, per-member contribution statement and rehearsed demo slots match docs/course_alignment.md. |
| GS-16 | T5 | Confirm rubric, deliverables and course-technology requirements | GS-00 | Supplied weights and objectives recorded in course_alignment.md and technology_alignment.md; project-specific mandates (including whether all MapReduce/Spark/Dask are required) distinguished from learning objectives. Section rubric/brief read and pasted into docs/course_alignment.md: project weight, required technologies, team-size rule, deliverable formats, due dates, individual-contribution grading, checkpoints. Effort reallocated per the documented rule before M2; rubric-conditional components scheduled or explicitly cut. |
| GS-17 | T2 | Ship UI ladder U2-U4 (review workspace, replay console, demo build) | GS-06, GS-07, GS-08, GS-09, GS-12 | U2: two reviewers complete the GS-10 labelling inside the UI; labels export with sampling weights and reason codes. U3: replay feed shows provisional->final transitions, the three delay metrics, censored/evicted alerts and per-day manifest status. U4: five per-question demo views, bounded full-year extracts, uncertainty read-outs, GFW panel or its recorded blocker; every on-screen number traceable to an artifact. |

## Open decisions: no silent defaults

| Question | Owner/task | What closes it |
|---|---|---|
| What is the submission date and required stack? | T4 / GS-00, T5 / GS-16 | Section rubric and brief pasted into docs/course_alignment.md; weights, team-size rule and deliverable formats confirmed |
| Who owns T1–T5 and integration? | Team / GS-00 | Named owners; T4 integration is a proposed responsibility |
| What cluster/storage resources are allocated? | T4 / GS-01, GS-13 | Scheduler quota, HDFS replication and measured capacity |
| Are MapReduce, Kafka, Avro and Mongo mandatory? | T4 / GS-00 | Rubric decision; required components cannot be silently removed |
| Can we query and compare GFW in the study footprint? | T5 / GS-04 | Authenticated pilot and comparable population; blockers explicitly escalated |
| Which reference mask distinguishes ports/anchorages? | T1 / GS-03 | Partly closed: NOAA designated anchorages and USACE Principal Ports (150 US port-limit polygons) registered with terms and measured footprints; WPI unavailable. Neither layer is complete, so missing context stays `unknown` |
| What baseline windows and spatial covering are defensible? | T1 / GS-06, T2 / GS-07 | Calibrated prior-only coverage and brute-force boundary parity |
| Which split/labels/thresholds are frozen? | T5 / GS-10 | Unseen holdout, review rubric, minimum adjudicable count, interval-width/usefulness criteria and config hash before evaluation |
| What if the full year cannot fit? | T4 / GS-13, team/instructor / GS-00 | Explicit revised-scope approval; partial data stay labeled partial |
| Which UI rung ships with each milestone? | T2 / GS-12, GS-17 | docs/ui_plan.md acceptance met per rung; a milestone without its UI rung is not done |

Order: access/reference/environment probes can run in parallel after GS-00. Core
correctness precedes scale; GFW access is checked early without making it a hidden
prerequisite for detector development. A blocked GFW comparison does not prevent
other experiments, but it does leave the proposal's external-validation question
unmet unless an alternative is approved and documented.