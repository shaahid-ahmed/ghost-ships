# Q3 identity/position evidence (GS-08, T3)

**Status: in progress.** A pure-Python reference implementation exists in
`ghost_ships.detectors.identity_evidence`; it is not a Spark job, does not read a persisted
lake (GS-05 has not published `silver/positions`), and carries no state across windows.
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

**Split patterns are reported as censored, never as candidates -- but only when the gap
itself is load-bearing.** A multi-track record is emitted only for an episode that itself
contains two or more tracks. To keep a pattern that gaps split apart from disappearing, each
MMSI with more than one episode is also assigned tracks over its whole run, ignoring the
gaps. A `split_patterns` record with status `censored_by_episode_gap` is emitted only when at
least two of these whole-run tracks reach `clone_min_track_fixes`, their fixes span more than
one episode, *and* no single episode, taken alone, already supplies `clone_min_track_fixes`
fixes from two or more of them. If one episode does, the candidate stood on its own inside
that episode: a fix the whole-run assignment happens to attach to one of its tracks from a
later episode (a compatible return visit, say) does not mean the gap split anything, so no
record is produced for it. Where the record is produced, it lists the substantial tracks
(fixes, start, end, number of episodes, row keys), `episodes_spanned`, `cross_gap_jumps`
(episode boundaries whose jump exceeds the clock-bounded review threshold), and `source_days`
(the `source_date`/`source_sha256` pairs backing those tracks' row keys, since that lineage
can change while `split_patterns` stays identical). It carries no switch or co-presence count
and never becomes a candidate: persistence across gaps is not evaluated, so it is neither
evidence for nor against a pattern.

Separately from any `split_patterns` record, the positive-dt speed path reports a pair of
reports on either side of an episode gap as an `exceeds_review_threshold` edge only if that
pair's clock-bounded speed exceeds the review threshold; a slow cross-gap pair leaves no
reported edge either (`test_slow_cross_gap_jump_leaves_no_output`), and across a **window
boundary** there is no cross-window edge at all, since no state is carried between windows
(GS-09; `test_separate_windows_have_no_cross_window_edge`). A pattern cut by a window
boundary cannot be completed, but it is no longer invisible when the window is declared (see
"Window-boundary censoring" below). `test_pattern_split_into_single_track_episodes_emits_no_multi_track_record` pins that a
fast cross-gap jump does still leave its own speed edge even when no multi-track record is
possible.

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

`tests/test_identity_evidence.py` (60 tests; the first 27 were written and observed failing before the module existed, each round of PR #39 review tests before its fix; three pin silent or ambiguous cross-gap/cross-window behaviour -- two for no reported edge at all, one for a clock-sensitive edge that lands just inside the clock-tolerance margin instead of staying silent -- and several more cover the `split_patterns`/`censored_by_episode_gap` record and its load-bearing-gap condition) builds fixtures through the real GS-05 adapter and `project_evidence`: exact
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
| `censored_by_episode_gap` split patterns | 1 (recorded before the load-bearing-gap fix; needs a re-run against this condition before being cited again) |
| MMSIs with more than one original vessel name | 0 |
| churn status | `not_evaluated` (disabled) |

Before the episode bound the same prefix gave 7 multi-track records (3 persistent); one
record spanned a gap longer than 10 min. Earlier run: wall time 23.8 s, peak RSS about 1.4 GB. These are prefix counts with provisional
thresholds, not a day, month or year rate, and not reviewed. No vessel identifiers are
recorded here.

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

- Read persisted `silver/positions` once GS-05 publishes it; record the full-day run (path
  built, see above) and multi-day runs.
- Cross-window track/conflict state (with GS-09), and chunk-size parity tests.
- Spark implementation with exact parity to this reference.
- Class-sensitive speed thresholds and the sweeps listed in [thresholds.md](thresholds.md);
  thresholds stay provisional until frozen on calibration slices (GS-10).
- The versioned GS-05 event schema (alert IDs, provisional/final, run IDs); GS-08 records
  carry local stable `event_id`s only.
