# Plan review and disposition

Reviewed November 18, 2026. This is a **design and scaffold consistency audit**, not
scientific validation or an independent external sign-off. The initial eight tests
passed but did not exercise the pipeline or the methodological failure modes below.

The review reads the proposal/plan/scaffold, checks primary-source metadata and docs,
revises the design, then adds regression tests for concrete unsafe scaffold behaviors.
The earlier "three passes" description was not evidence of external validation.

## Findings corrected

"Plan fixed" means a coherent design/acceptance gate now exists. It does **not** mean
the future detector or distributed runtime has been implemented.

| ID | Severity | Confirmed loophole | Disposition and test/gate |
|---|---|---|---|
| R01 | Critical | README promised all-US/intentional/secret/fake outcomes the observations cannot establish | Claim narrowed to candidate patterns in the published dataset; limitations and abstention mandatory. GS-00/15 verify report language. |
| R02 | Critical | Source naming and coverage were assumed; static identity provenance ignored | Checked `.csv.zst` listing with 366 daily files, excluded Alaska and provider corrections; no raw-churn claim. Metadata and dated listing saved; GS-02 still needs actual row/file validation. |
| R03 | Critical | Five reports in a cell/hour were treated as proof the receiver worked for the missing vessel | Replaced with distinct-other-vessel baseline design, endpoint uncertainty and supported/drop/unknown states. Unsafe boolean helper disabled and regression-tested; GS-06 implements the full rule. |
| R04 | Critical | GFW matched unrelated vessels by nearby location/time, with repeated reference reuse | Identity-first interval-aware one-to-one matching now required. Proximity-only matcher disabled; test proves it cannot report a match for unrelated vessels. Full GS-10 matcher remains to implement. |
| R05 | High | GFW treated as independent ground truth and as labels for the score trained against it | External algorithm agreement only; dated comparable population, dual denominators, no pseudo-label fitting, N/A for no overlap. Early GS-04 query and GS-10 holdout controls. |
| R06 | High | Flag-only labeling and the same sample for tuning/evaluation inflate performance | Separate calibration/holdout, blinded two-reviewer rubric, unknown fractions, intervals and unflagged miss audit. Synthetic correctness separated from real-world validity. GS-10/15. |
| R07 | Critical | Same-cell-only/time-bin-only pair joins lose boundary encounters | Conservative neighboring-cell/adjacent-bin covering, exact checks, brute-force parity and canonical pair dedup. GS-07 must pass dateline/high-latitude/corner controls. |
| R08 | High | Encounter duration could bridge hours of unobserved separation; ports equated with anchorages | Bounded report-time and contact-gap rules, sampled rather than guaranteed continuous contact, WPI/anchorage uncertainty. GS-03/07. |
| R09 | High | Bucketing falsely promised no quadratic work; date+cell directories create small-file risk | Date-only physical partitions, separate shuffle keys, skew/pair counts, subdivision/index fallback without truncation; GS-07/13 cost gates. |
| R10 | Critical | Cleaning/segmentation could erase identity conflicts and gaps; day/year stitching unspecified | Evidence branch before motion filtering; exact-duplicate vs conflict policy; carry state and censoring. GS-05/08 compare partitioned and global pilot runs. |
| R11 | High | Duplicate timestamps became infinite-speed teleportation; 50 kn called impossible for every ship | Nonpositive-dt speed path rejected; same-time conflict branch required. Regression test fixed; class/persistence analysis remains GS-08. |
| R12 | Critical | Historical replay used original time against current wall clock; watermark treated as latency promise | Separate acquisition, processing and finalization delay, explicit replay clock and provisional lifecycle, idle/late/restart parity. GS-09; no live-feed claim. |
| R13 | High | Blind event append duplicates reruns; schema omits partition/date and reproducibility fields | Versioned event/manifest contract and stable IDs; unsafe writer disabled with a no-write test. GS-05 owns actual atomic snapshot publication. |
| R14 | High | Missing detector scores become zero; an unimplemented draught detector has weight | Composite disabled by default, draught removed, unknown input remains unknown; score validation regression tests. No calibrated-probability claim. |
| R15 | High | Calendar/capacity invented; three-month fallback contradicts full-year commitment | Deadline/rubric/owner kickoff, measured storage including replication/spill/staging/state, complete 366-day manifest gate. Any reduced scope needs explicit approval, GS-00/13/14. |
| R16 | High | Benchmark could reward a weak baseline, changed semantics or warm-cache advantage | DuckDB + Spark local + cluster separated; equal workload/output checks, resource records, repeated cold/warm measurements and honest failures. GS-11. |
| R17 | High | Quickstart/stubs claimed success; HDFS errors swallowed; clean erased checkpoints; Compose untested | README now states exact skeleton status; sample/dashboard fail nonzero, HDFS failures propagate, no raw overwrite, clean preserves data/state, Compose opt-in and loopback-only. Safety tests exercise these cases; GS-01/02/12 still build the real path. |
| R18 | Medium | Repositories called high-signal/highly starred without counts or license checks | Public API snapshot + actual README review now distinguish popular infrastructure from low-star domain examples. Unreviewed SAR/dashboard projects removed as authorities; no code copied. |

## Second review round (two independent-context readers, same model)

Both readers re-ran the artifacts adversarially; their executed probes reproduced R03, R04,
R11 and R14 independently. New defects they found, and the disposition applied here:

| ID | Severity | Confirmed loophole | Disposition and test/gate |
|---|---|---|---|
| R19 | High | `data_root` and per-layer `*_dir` keys were independently configured, so an HDFS root would be silently ignored; package was never distributed to executors | Single `data_root` base URI; `lake_path` derives and validates every layer, including checkpoints. Legacy keys are now rejected by a config test and a path-derivation test. Executor packaging and profile logging are GS-01 acceptance. |
| R20 | Critical | Position QC could delete a bad-coordinate report and splice its neighbors into a fabricated "gap" | Gap duration now reads a `heard_at` timeline built from every usable MMSI/time receipt; unknown position breaks geometric evidence but is not silence. GS-05 acceptance requires the bad-coordinate fixture. |
| R21 | High | Event schema lacked types/nullability and adapters, and a provisional stream alert had no identity distinct from the final event | Typed/enumerated schema with nullable `window_end`/geometry and reasons; persisted `alert_id` for provisional episodes, canonical `event_id` only at finalization, with revisions/aliases instead of duplicates. GS-05/GS-09. |
| R22 | High | Replay could use future returns, later metadata or annual identity counts to decide a past "live" alert | All streaming features are as-of the decision time; a test changing only future records must leave earlier alerts unchanged (GS-09 acceptance). |
| R23 | Critical | The promotion gate could pass on an all-unknown sample or an arbitrary recorded number | Minimum adjudicable count and interval-width/usefulness criteria must be predeclared; both config keys ship `null`, so promotion is explicitly BLOCKED. Wilson/design-aware intervals named; gates report PASS/FAIL/BLOCKED with artifacts. |
| R24 | High | GFW gap comparison conflated dataset products and thresholds | Recorded that classified AIS-disabling requires >=12 h, >=50 nm from shore and satellite-reception conditions, which this NOAA source cannot reproduce; GS-04 must record the returned dataset's own definition. A comparable subset may be empty, reported as N/A. |
| R25 | Medium | Benchmark could claim scaling from one allocation and stop timers before Spark materialized | Fixed-input multi-core allocations where available (otherwise the claim is limited to engine comparison); full materialization before timing stops. GS-11 acceptance. |
| R26 | Medium | Capacity formula applied one replication factor to mixed local/HDFS layers and omitted checkpoints | Per-layer `sum(replication_i * retained_bytes_i)`, with local spill/scratch budgeted separately and HDFS checkpoints counted. GS-13 acceptance. |

Reviewer claims I did **not** accept as stated:

- "GFW documented naive gaps exceed six hours" — NOT CONFIRMED in the fetched caveats page;
  the saved text states the >=12 h rule. The plan cites 12 h, not 6 h.
- "No spoofing event type" — CONFIRMED against the Events API list (fishing, encounters,
  loitering, port visits, AIS-off/gaps, longline sets); recorded as a comparability limit.
- Spark watermark semantics — CONFIRMED in the 3.5.7 streaming guide; idle-stream behavior
  remains a GS-09 test rather than a documentation claim.

## Execution dependencies still open

All implementation tasks in `tasks.json` remain **planned**. The plan is no longer
allowed to hide these prerequisites behind a demo claim:

- **GS-00:** actual submission deadline, rubric and named team-role assignments.
- **GS-01/13:** usable cluster/runtime, dependency lock and measured storage/compute budget.
- **GS-02/03:** complete-file ingestion/schema probe, contextual data access/terms and coverage.
- **GS-04:** GFW token/access/version/comparability. If unavailable, the proposal's external
  validation question remains unmet unless an alternative is explicitly approved.
- **GS-05–15:** actual lake, detectors, stateful replay, evaluation, scaling and UI work.

No full AIS files, authenticated GFW responses, cluster jobs, Docker services, actual
vessel labels, precision figures or speedup measurements were produced in this review.
Disabling a misleading prototype is a safety correction, not delivery of its replacement.

## Verification record

- Baseline: 8 local unit tests passed before edits; no git repository/HEAD exists.
- New behavioral tests were first observed failing against the unsafe behavior, then passing
  after correction: unrelated-vessel GFW matching; report-count coverage inference;
  duplicate-time speed; missing score input; unversioned append; fake downloader success;
  swallowed HDFS upload failure; checkpoint deletion; fake dashboard success; default Compose.
- Second-round fixes added their own failing-then-passing checks: layer-path derivation from
  `data_root`, rejection of legacy per-layer keys, and explicitly unset promotion gates.
- Course-alignment pass added `docs/course_alignment.md` (per-member questions, minimum
  gradeable units, technology coverage, report/demo plan) plus GS-16, with a negative-controlled
  structure checker: dropping a question row, pointing a question at a nonexistent task, or
  renaming a required section each make the suite fail.
- Final state: 34 local tests pass; all modules compile; both shell stubs parse; citation
  verification passes for PLAN.md (strict) and the data dictionary. The rubric itself is
  unverified: the only weighting reference found is a publicly posted different-section policy,
  recorded as a lead for GS-16, not as this section's rule.
- No tests here establish detector accuracy or distributed operational readiness.
