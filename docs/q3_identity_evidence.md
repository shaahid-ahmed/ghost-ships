# Q3 identity/position evidence (GS-08, T3)

**Status: in progress.** The decision code is the pure-Python reference in
`ghost_ships.detectors.identity_evidence`. A **local-mode Spark path**
(`identity_evidence_spark`, below) partitions by MMSI and calls that same code on executors;
it is tested for exact parity on fixtures and one bounded local probe. A **persisted-silver
reader** (`identity_evidence_silver`) reads one GS-05 `silver/positions` day straight into
that Spark path; neither path has run on YARN, and neither carries state across windows.
Everything it emits is a *candidate inconsistency* for review. An identity conflict is a
conflict: it is not evidence of spoofing, of a second physical transmitter, of a cloned
hull, or of intent.

## Input

GS-05 `silver/positions` rows exactly as pinned in
[silver_positions_contract.md](silver_positions_contract.md). `obs_from_position` validates
every column and fails closed (nine-digit string MMSI, 64-hex keys, canonical UTC
`...Z` time matching `date`, valid coordinates, explicit `same_time_conflict`, positive
`duplicate_multiplicity`, a real calendar `source_date` matching `source_file`). One call
accepts exactly one `source_snapshot` and one `source_sha256` per source day; rows from
different snapshots are rejected, never merged into one conflict or track, because no
cross-snapshot lineage is defined. The GS-05 conflict flag is recomputed per MMSI/second;
any disagreement raises instead of guessing. Input is bounded by `max_records`; exceeding
it returns nothing.

These are **shape and consistency checks, not authenticity checks**. They cannot show that
a digest, snapshot or row key belongs to a real archive or physical row; that needs GS-05
to bind projected rows to a verified, published lake. Until then, results are only as
trustworthy as the rows supplied (the probe below recomputes the archive digest against
the validated manifest, but its snapshot is still that digest, not a verified input set).

## Three separate paths

| Path | Rule | Output | Never |
|---|---|---|---|
| Duplicate | same MMSI, same second, same point (also when other points share that second) | `duplicates`: physical row keys, each row's GS-05 exact raw multiplicity, `in_conflict_group` | a speed, or dropping a physical row |
| Same-time conflict | same MMSI, same second, different points | `conflicts`: max separation and, per distinct position, its row count, row keys and exact raw multiplicities | a speed (no infinite-speed travel), a chosen winner |
| Positive elapsed time | consecutive distinct report seconds of one MMSI (across episodes too), every point pair | `speed_edges` with nominal speed and a clock-bounded lower bound | a pair with `dt <= 0` |

Speed edges: nominal = distance / dt. Lower bound = distance / (dt + 2 x
`identity_clock_tolerance_seconds`), i.e. both stamps may be off by the tolerance.
Lower bound above `teleport_max_knots` -> `exceeds_review_threshold`; nominal above but lower
bound not -> `clock_sensitive` (reported, not an outlier); otherwise counted only. An edge
touching a conflicting second is marked `endpoint_conflict`.

## Persistence (multi-track candidates)

Persistence is bounded to an **episode**: a run of one MMSI's valid-position report seconds
with no gap longer than `identity_episode_max_gap_minutes` (provisional 10 min). Tracks,
isolated jumps and multi-track records are built per episode and reset at each longer gap,
so a report hours later cannot add switches or co-presence to an earlier episode. Each
multi-track record carries `episode_start`, `episode_end` and `episode_seconds`.

**Split patterns are reported as censored, never as candidates -- when the gap itself is
load-bearing.** A multi-track record is emitted only for an episode that itself contains two
or more tracks. To keep a pattern that gaps split apart from disappearing, each MMSI with more
than one episode is also assigned tracks over its whole run, ignoring the gaps; tracks with at
least `clone_min_track_fixes` fixes are substantial. Each **pair** of substantial tracks is
judged on its own:

- **complete:** some single episode supplies `clone_min_track_fixes` fixes from *both* tracks,
  so that pattern was fully observable inside the episode and is reported, if at all, by that
  episode's multi-track record. A fix the whole-run assignment attaches from a later episode
  (a compatible return visit, say) does not make the gap load-bearing.
- **split:** no single episode does, and the pair's fixes span more than one episode.

A `split_patterns` record with status `censored_by_episode_gap` is emitted when at least one
pair is split. A complete pair elsewhere in the same MMSI's run never suppresses it. A track
that already forms a complete pair is attributed to that pattern and is not re-paired across
gaps with unrelated tracks (conservative: a split involving such a track is not reported).
The record lists the tracks that belong to split pairs (fixes, start, end, number of
episodes, row keys), `episodes_spanned`, `cross_gap_jumps` (episode boundaries where a jump
between those tracks' fixes exceeds the clock-bounded review threshold), the run's
`source_snapshot`, and `source_days` (the `source_date`/`source_sha256` pairs behind those
row keys). It carries no switch or co-presence count and never becomes a candidate:
persistence across gaps is not evaluated, so it is neither evidence for nor against a
pattern.

Separately from any `split_patterns` record, the positive-dt speed path evaluates the pair of
reports on either side of each gap like any other pair:

- **Across an episode gap, inside one window:** the speed path evaluates the pair of reports
  on either side of the gap like any other pair, so it can leave one of two edges or none:
  - `exceeds_review_threshold`, if the pair's clock-bounded lower-bound speed exceeds the
    review threshold;
  - `clock_sensitive`, if only its nominal speed exceeds the threshold (the lower bound,
    computed with `dt + 2 x identity_clock_tolerance_seconds`, does not). This happens for a
    gap just past the episode limit: a 601 s gap with nominal speed about 50.08 kn and lower
    bound about 49.92 kn at the default 1 s tolerance and 50 kn threshold;
  - **nothing**, if neither speed exceeds the threshold. A long gap divides the distance by a
    long time, so this is common: two reports about 310 km apart, 23 hours apart, give two
    episodes, zero multi-track records and zero reported speed edges (the pair is only
    counted in `positive_dt_pairs_evaluated`).
- **Across a window boundary:** there is **no cross-window speed edge at all**, because no
  state is carried between windows (GS-09). The same two reports evaluated in separate
  windows produce no edge and no evaluated pair. A pattern cut by a window boundary cannot
  be completed either, but it is no longer invisible when the window is declared: records
  whose episodes lie within one episode gap of a declared window's edge are flagged
  `left_censored`/`right_censored` (see "Window-boundary censoring" below), on both
  `split_patterns` and `multi_track` records.

Patterns that no split record covers (a single substantial track on each side, a split
involving a track of a complete pattern) can therefore be under-reported, and absence of
output is not evidence that no pattern exists. Tests pin every case:
`test_pattern_split_into_single_track_episodes_is_reported_as_censored`,
`test_a_complete_earlier_episode_does_not_suppress_a_later_split`,
`test_split_record_binds_its_source_snapshot`,
`test_a_clock_sensitive_cross_gap_edge_is_reported_not_silent`,
`test_slow_cross_gap_jump_leaves_no_output`,
`test_separate_windows_have_no_cross_window_edge`,
`test_limitations_do_not_claim_a_cross_gap_edge_always_appears` and, for the window flags
specifically, `test_split_records_carry_edge_flags`.

Within an episode, distinct points are assigned in time order to the existing track whose last point they can
reach without the clock-bounded speed exceeding the threshold (closest first), else to a new
track. This greedy assignment is deterministic and order-independent of the input rows
(sorted by time, then point, then row key), but it is a heuristic, not an optimal partition.

- `isolated_jump`: a single point inconsistent with both neighbours while the neighbours
  agree, and whose track has fewer than `clone_min_track_fixes` fixes. Consistent with a bad fix.
- `persistent_multi_track_candidate`: at least two tracks with `clone_min_track_fixes`
  fixes; persistence counted **per second**, never per flattened point; and at least one
  cross-track pair within `clone_window_minutes` and at least `clone_min_separation_meters`
  apart. Persistence means either `track_switches` >= `clone_min_alternations` (changes
  between seconds in which exactly one of those tracks reports, e.g. A-B-A = 2) or
  `co_present_timestamps` >= `clone_min_alternations + 1` (seconds in which two or more of
  them report at once, i.e. repeated same-time conflicts). Both need three distinct seconds
  by default. Repeated same-time conflicts therefore qualify without any speed being claimed.
- `transient_multi_track`: two or more tracks that miss any of these, with the failing
  reasons (`track_below_min_fixes`, `persistence_below_min`,
  `no_near_simultaneous_separation`).

Shared or misconfigured MMSIs, receiver/relay artefacts and bad fixes remain plausible
explanations for every status.

## Provider-modified static identity

`static_identity_report` reads GS-05 **bronze** rows (silver positions carry no static
fields). Per MMSI it keeps the original `vessel_name`, `imo`, `call_sign` and `vessel_type`
values verbatim, counts whitespace/case-normalised distinct values, counts missing values
separately (a missing name is never a new identity), and marks every vessel
`identity_provenance: provider_modified_possible`. NOAA/BOEM correct some identity attributes
using AVID and do not mark which values changed ([PLAN ref 1](../PLAN.md)), so raw broadcast
churn is **not recoverable** from this source. With `identity_churn_enabled: false` (the
default) churn is `not_evaluated`; if enabled it is an exploratory count of distinct
normalised names over the supplied rows only, still labelled with these limitations.

## Window-boundary censoring

`check_identity_evidence(..., window=(start, end))` takes the span the input covers (UTC
`...Z`, end exclusive). Every row must fall inside it, or the run fails. Each multi-track
and split record gets `left_censored`/`right_censored`: true when its (first/last) episode
lies within `identity_episode_max_gap_minutes` of the window's start/end, i.e. the pattern
may continue outside the window. `counts.episodes_left_censored`/`episodes_right_censored`
count edge episodes of every kind, so single-track patterns cut at an edge (which produce no
record) are visible in aggregate. Without a window the result says
`window.evaluated: false` and the flags are null. Flags never change statuses or event IDs.
`scripts/identity_evidence_full_day.py` declares the calendar day as the window; the prefix
probe declares none (its cut is a sampling choice, stated with its results). The flags are a
local censoring signal, not cross-window state (GS-09).

Author-reported local check (ad hoc, 2026-12-12, local VM; the full-day script's
manifest-path check refuses the VM's mount path, so this ran the same library calls
directly): on the 2024-01-01 200,000-row prefix with the calendar day declared as the
window, the partitioned (256 buckets) and in-memory results are identical, including all 46
event IDs (all unique). 10,843 of 13,410 episodes and all 7 multi-track/split records are
`left_censored` (the prefix covers 00:00-00:47, so most patterns may have begun on
2023-12-31); none is `right_censored`, because a prefix cut is not a window edge, which is
why the prefix probe declares no window.

## Event IDs

Every record has a stable `event_id` (32 hex): a SHA-256 over `gs08_identity_evidence`, the
detector version (`gs08-reference-0.1`), the config hash (16 hex over every setting), the
source snapshot, the record kind, the MMSI, the record's times and its sorted row keys, the
same recipe GS-06 uses. The result also names `detector`, `detector_version` and
`config_hash`. IDs do not depend on input order, bucket count or the window; they change
when any setting or the snapshot changes. They are GS-08-local: the versioned GS-05 event
schema (alert IDs, provisional/final, run IDs) is not built.

## Tests

`tests/test_identity_evidence.py` (62 tests; the first 27 were written and observed failing before the module existed, each round of PR #39 review tests before its fix; three pin silent or ambiguous cross-gap/cross-window behaviour -- two for no reported edge at all, one for a clock-sensitive edge that lands just inside the clock-tolerance margin instead of staying silent -- and several more cover the `split_patterns`/`censored_by_episode_gap` record and its load-bearing-gap condition, the stable `event_id` and window-boundary censoring) builds fixtures through the real GS-05 adapter and `project_evidence`: exact
duplicates, same point with different fields, far and tiny same-time conflicts, positive-dt
jumps, a plausible 30 kn vessel, one-second jitter (`clock_sensitive`; an outlier only with
zero tolerance), out-of-order jittered stamps, a single bad fix, fast alternation, alternation below the clone separation, alternation slower than the
episode gap, the reviewed 23-hour return (stays transient; persistent only if the episode
gap is widened to 24 h),
repeated same-time conflicts (0 switches, 3 co-present seconds), two co-present seconds
(not enough), switches counted only between single-track seconds, too few switches,
duplicates inside a conflict second, input-order invariance, fail-closed contract
violations (impossible source days, mixed snapshots, two digests for one day, badly shaped
keys), the record bound, config mapping and static-identity limits.

## Bounded real-data prefix probe (2024-01-01)

```bash
python3 scripts/identity_evidence_probe.py --date 2024-01-01 --max-rows 200000
```

Re-run 2026-12-09 UTC after the second PR #39 review (episode bound) on the local Cowork VM (Python 3.10.12) against the archive whose SHA-256
`04e80b2f…54cb2d` matches the latest validated GS-02 manifest entry. **Prefix only**: the
first 200,000 data rows, positions 00:00:00–00:47:13 UTC; tracks are cut at the prefix and
the snapshot is the archive digest, not a verified input set. Aggregate output:

| Measure | Value |
|---|---|
| rows -> bronze / heard_at / positions / quarantine | 200,000 -> 200,000 / 200,000 / 200,000 / 0 |
| MMSIs | 11,419 |
| duplicate groups / same-time conflict groups | 0 / 0 |
| positive-dt point pairs evaluated | 188,581 |
| edges `exceeds_review_threshold` / `clock_sensitive` | 37 / 0 |
| `isolated_jump` | 2 |
| persistence episodes | 13,410 |
| multi-track records (persistent candidates) | 6 (3) |
| `censored_by_episode_gap` split patterns | 1 (re-run 2026-12-13 after the per-pair load-bearing rule and snapshot binding; other counts unchanged) |
| MMSIs with more than one original vessel name | 0 |
| churn status | `not_evaluated` (disabled) |

Before the episode bound the same prefix gave 7 multi-track records (3 persistent); one
record spanned a gap longer than 10 min. Earlier run: wall time 23.8 s, peak RSS about 1.4 GB. These are prefix counts with provisional
thresholds, not a day, month or year rate, and not reviewed. No vessel identifiers are
recorded here.

## Spark path (local mode)

`ghost_ships.detectors.identity_evidence_spark` runs the same checks on Spark. Run-wide
fail-closed checks are Spark aggregates (no duplicate `source_row_key`, one
`source_snapshot`, one `source_sha256` per `source_date`). The rows are repartitioned by MMSI
and sorted within partitions, and each vessel's rows go through `check_identity_evidence` on
the executors, so validation, thresholds and decisions are the reference's own code. The
per-vessel bound (`max_records_per_mmsi`) is enforced while rows are buffered, so one huge
MMSI group fails before it is held in executor memory (`tests/test_identity_spark_batching.py`,
stdlib tests, no Spark needed). The driver merges per-vessel results in MMSI order. Static
identity (bronze rows) stays in the reference.

**Input and output limits.** `positions_frame` is a driver-side loader for fixtures and
bounded probes: rows pass through the driver before Spark sees them, so it requires an
explicit `max_rows` and raises on the first row over it, before anything reaches Spark
(stdlib tests in the same file). It is not a lake reader itself; reading a persisted
`silver/positions` table on the executors is `identity_evidence_silver.select_positions_day`
(below). Per-vessel results are collected to the driver; no size limit for that has been
measured, and no full-day or larger run has been made on this path. `max_records_per_mmsi`
bounds one vessel's buffer on an executor, not the run's total memory or disk.

`tests/test_identity_evidence_spark.py` (9 tests, run by `make test-spark` and the
spark-parity CI job; skipped without pyspark/Java) compares complete result dicts with the
reference on every hand-written scenario, a seeded random set of 40 vessels and changed
settings, at 1, 3 and 8 partitions, plus empty input and fail-closed cases (mixed snapshots,
two digests for a day, duplicate row keys, an impossible source day inside a partition, the
per-vessel bound).

**Spark-parity CI failure at `45fcbd7`.** The reference gained `split_patterns` and the
run-level `detector`/`detector_version`/`config_hash`/`window` fields (via `#46` and the
event-ID work) after this path's merge was written; the merge still only concatenated the
five original record lists and carried only `params`/`limitations`, so `test_seeded_random_vessels`
failed a full-dict comparison (missing `split_patterns` and the four run-level keys). Fixed
by adding `split_patterns` to the merged lists and carrying `detector`, `detector_version`,
`config_hash` and `window` from a reference call on an empty batch (these do not vary per
vessel, so there is nothing to merge), plus an assertion that the merged result's keys equal
the reference's, the same guard `identity_partitioned.py` already uses. Every list's records
already carried their own `event_id`, computed inside the per-vessel reference call with the
same `config_hash`/`source_snapshot` on every vessel; only the top-level keys were missing.
Verified with real Spark (`local[2]`, pyspark 3.5.3): all 9 tests pass, including the two
fixtures that previously failed.

Real-data parity, 2026-12-09 UTC on the local Cowork VM (PySpark 3.5.3 from
`requirements-dev.lock`, Java 11, `local[2]`, 8 partitions):

```bash
python3 scripts/identity_evidence_probe.py --date 2024-01-01 --max-rows 200000 --spark-parity
```

On the same 200,000-row prefix as above, the Spark result is identical to the reference
(`spark_parity.identical: true`). These are **author-reported local probe figures**
(Spark stage 16.5 s, and 22.5 s on the re-run after the buffering fix), not benchmarks and
not evidence that a full day is feasible on this path; the output JSON is not committed. This is local mode on one machine, not a
cluster run, and not a speed comparison. In this VM log4j prints a host-name warning to
stdout before the JSON summary; it is environmental, not part of the result.

## Persisted-silver reader (branch `t3/gs-08-silver-reader`)

`ghost_ships.detectors.identity_evidence_silver.select_positions_day` reads one persisted
GS-05 `silver/positions` day (`docs/gs05_publish_silver_day_run.json`: generation
`silver-2024-01-02`, 7,292,731 rows) on Spark and returns a DataFrame matching
`identity_evidence_spark.POSITION_SCHEMA` exactly, ready for `check_identity_evidence_spark`
with no conversion. Unlike GS-07's `close_pairs_silver` (a spatial/speed study box), it keeps
every valid-position row of the day: identity evidence needs a vessel's whole day, not a
region. It requires the frozen schema and a UTC session, checks every row belongs to the
requested `source_date` and one `source_snapshot`, requires whole-second UTC times (formatted
to canonical `...Z` on the JVM, never collected as `TimestampType`), and fails the whole day
closed if the row count exceeds `max_rows` -- no box/speed filter to size the day down first,
so this bounds the day's full row count.

`scripts/gs08_silver_day.py` is the bounded one-day driver (mirrors GS-07's
`gs07_silver_day.py`): reads the positions day, runs `check_identity_evidence_spark`, and
writes an identifier-free `--receipt` (counts, params, limitations, application id) and a
private `--events` JSONL (one evidence record per line, with MMSIs) -- refusing to overwrite
either. `scripts/run_gs08_silver_yarn.sh` is the YARN runner (mirrors
`run_gs07_silver_yarn.sh`); it has now been run on the real cluster against GS-05's published
2024-01-02 day: `docs/gs08_silver_day_yarn_run.json` (application
`application_1788279331828_16639`, 7,292,731 rows) paired with
`docs/gs08_silver_day_yarn_status.txt` (FINISHED/SUCCEEDED). `tests/test_identity_evidence_silver.py`
covers schema drift, the UTC-session/host-timezone requirement, day/snapshot/cap fail-closed
checks, and end-to-end equality with the pure-Python reference.

## Full-day path (MMSI-partitioned, single machine)

The in-memory prefix path holds every row; a whole day (about 7.3M rows) does not fit a
small machine that way. `ghost_ships.detectors.identity_partitioned` runs two passes:
pass 1 streams the whole day once through the GS-05 row adapter, counts quarantined rows
by reason and writes each bronze row's ordinal and 17 raw strings to an MMSI bucket (stable
CRC-32 of the MMSI; gzip CSV in a temporary folder) plus a pass-1 summary; pass 2 re-adapts,
projects and checks one bucket at a time and merges in MMSI order. Every GS-05 grouping and
every GS-08 check is per MMSI, so the split cannot change any result. Pass 2 refuses a
bucket whose row count differs from the pass-1 summary, a summary for another source or
bucket count, and a bucket over `max_bucket_records` (no partial result). The decoder must
exit 0 after the whole stream, or nothing is reported.

`tests/test_identity_partitioned.py` (11 tests) checks the merged output equals one in-memory
pass for 1, 2, 3 and 7 buckets on a fixture with every path (including the 23-hour-return
episode case and quarantine rows), plus conservation, the bucket bound, foreign provenance,
stale buckets and a tampered bucket.

Real-data parity, 2026-12-09 on the local Cowork VM (Python 3.10.12, 256 buckets):

```bash
python3 scripts/identity_evidence_full_day.py --date 2024-01-01 --parity-prefix 200000
```

On the same 200,000-row prefix, identity, static-identity and projection results are
identical between the in-memory and partitioned paths (largest bucket 1,365 rows; counts as
in the prefix table above; 77.1 s for both paths together).

Full day: `python3 scripts/identity_evidence_full_day.py --date 2024-01-01 --out
data/gold/q3_identity/2024-01-01-full-day.json`. **Not yet run**: the run outlasts the
session's remote-command limit, so it is to be run locally and its summary recorded here.
**The full-day acceptance gate is not met by the figures above.** The 200,000-row prefix
and parity numbers are a bounded sample (author-reported, not an identifier-free committed
artifact); they establish that the partitioned path matches the in-memory path on that
prefix, nothing about the complete day. Do not cite this section as a full-day result until
a real complete-day run is made, its aggregate (no MMSIs, no vessel names, source-bound to
the archive digest and row count) is committed with its hash, and a test pins that hash the
way `TestAcceptanceEvidence` does for GS-04's acceptance summary.

## Remaining for GS-08

- Multi-day runs (one real day, 2024-01-02, has been run on YARN; see above).
- Cross-window track/conflict state (with GS-09), and chunk-size parity tests.
- A persisted output table instead of collecting results to the driver.
- Class-sensitive speed thresholds and the sweeps listed in [thresholds.md](thresholds.md);
  thresholds stay provisional until frozen on calibration slices (GS-10).
- The versioned GS-05 event schema (alert IDs, provisional/final, run IDs); GS-08 records
  carry local stable `event_id`s only.
