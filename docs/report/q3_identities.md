# Report draft — Q3 identities (sections 4 and 5.3, owner T3)

**Draft, not final.** Section numbering follows the report skeleton in
[course_alignment.md §5](../course_alignment.md). Every number here must come from a committed
artifact or a recorded run; anything not yet run says so.

> **Cluster-verified full-day run exists.** GS-08 (PR #39, #46 and the full acceptance close)
> is complete. Beyond the prefix probe below, a real one-day run has executed end-to-end on
> Spark/YARN against a copy of GS-05's published silver day's positions, staged under `/tmp` and
> bound to the published generation's snapshot (`99d28685…`), and is the evidence of record for
> §5.3 (see `docs/gs08_silver_day_yarn_run.json`). Dev-month and year-wide Q3 runs remain pending
> on GS-10/GS-14.

**Question (Q3).** How many vessel identifiers (MMSIs) show position reports that jump
implausibly fast, appear in two places at once, or keep changing static identity?

**What Q3 can and cannot show.** It reports *inconsistencies in the published records* for
human review. An identity conflict is a conflict: none of these signals establishes spoofing,
a second physical transmitter, a cloned hull or any intent. Bad GPS fixes, receiver timing,
shared or misconfigured MMSIs and provider processing all produce the same patterns.

---

## 4.3 Method — identity/position evidence (GS-08)

### Input and provenance

The checks consume the GS-05 `silver/positions` row contract: one row per positioned AIS
report, with the raw-file digest, a stable physical-row key, an explicit
`same_time_conflict` flag and the exact raw duplicate multiplicity. A row outside the contract
fails the run rather than being repaired. Inputs must have a real calendar source day, a single
source snapshot per run and a single archive digest per source day; rows from different
snapshots are never merged. These are **shape and consistency checks only**. They cannot show
that a digest or row key belongs to a real archive row; that needs the GS-05 lake to bind
projected rows to verified inputs, which is not yet built.

### Three separate evidence paths

The central design rule is that three situations which naive code conflates are kept apart:

| Path | Situation | What is reported | What is never done |
|---|---|---|---|
| Duplicate | Same MMSI, same second, same point | The group, every physical row key and its raw multiplicity | No speed; no row dropped |
| Same-time conflict | Same MMSI, same second, different points | Separation, and per position its rows and multiplicities | No speed (it is not "infinite-speed travel"); no winner chosen |
| Positive elapsed time | Consecutive report seconds of one MMSI | Implied speed for every point pair | Never computed for `dt <= 0` |

A duplicated point inside a conflict second is reported on both paths, so neither loses
evidence.

### Speed and clock error

Implied speed is distance divided by elapsed time. NOAA timestamps have one-second resolution
and receivers can mis-stamp, so each speed also gets a lower bound that lets each timestamp be
off by `identity_clock_tolerance_seconds` (provisional: 1 s):
`lower = distance / (dt + 2 × tolerance)`. Only a lower bound above the review threshold
(`teleport_max_knots`, 50 kn) is `exceeds_review_threshold`. A pair that exceeds it only
nominally is `clock_sensitive` and is reported separately, never counted as an outlier. Example:
40 m in 1 s is about 78 kn nominally, but only about 26 kn if both stamps may be off by a second.

### Persistence: from single jumps to multi-track candidates

A single fast jump can be consistent with a bad fix, so persistence is required before anything is
called a multi-track candidate.

1. **Episodes.** Each MMSI's reports are split into episodes wherever the MMSI goes unheard
   (with a valid position) for more than `identity_episode_max_gap_minutes` (provisional:
   10 min). All persistence is evaluated within one episode, so a report hours later cannot
   add evidence to an earlier pattern.
2. **Tracks.** Within an episode, points are assigned in time order to the existing track they
   can reach without the clock-bounded speed exceeding the threshold (closest first), or start
   a new track. The assignment is deterministic and independent of input order, but it is a
   greedy heuristic, not an optimal partition.
3. **Labels.**
   - `isolated_jump`: one point inconsistent with both neighbours while the neighbours agree,
     on a track with fewer than `clone_min_track_fixes` (3) fixes. This is the bad-fix pattern.
   - `persistent_multi_track_candidate`: at least two tracks of at least 3 fixes, at least one
     pair of fixes on different tracks within `clone_window_minutes` (10) and at least
     `clone_min_separation_meters` (50 km) apart, and persistence counted per second:
     at least `clone_min_alternations` (2) switches between seconds where exactly one track
     reports (A-B-A), or at least 3 seconds where several tracks report at once (repeated
     same-time conflicts, with no speed claimed).
   - `transient_multi_track`: two or more tracks that miss any of these, with the failing
     reasons listed.

### Static identity (provider-modified fields)

Vessel name, IMO, call sign and type are summarised per MMSI from bronze rows: originals are
kept verbatim, whitespace/case-normalised values are counted, and missing values are counted
separately (a missing name is never a new identity). NOAA corrects some identity attributes
using the US Coast Guard's AVID and does not mark which values changed, so **raw broadcast
identity churn is not recoverable from this source**. Every vessel is labelled
`provider_modified_possible`, and the churn count stays `not_evaluated` while
`identity_churn_enabled` is false (the default). Q3's third sub-question can therefore only
be reported as non-identifiable or provenance-qualified.

### Thresholds are hypotheses

| Setting | Value | Status |
|---|---|---|
| `teleport_max_knots` | 50 kn | Review threshold, not a physical limit; fast craft exist |
| `identity_clock_tolerance_seconds` | 1 s | Provisional |
| `clone_window_minutes` / `clone_min_separation_meters` | 10 min / 50 km | Provisional |
| `clone_min_track_fixes` / `clone_min_alternations` | 3 / 2 | Provisional |
| `identity_episode_max_gap_minutes` | 10 min | Provisional |

None has been calibrated. Planned sensitivity sweeps are listed in `docs/thresholds.md`; they
run only on calibration slices, and values are frozen before the GS-10 holdout is opened.

### Abstention rules

- Same-time conflicts never receive a speed or a chosen position.
- A nominal-only speed excess is `clock_sensitive`, not an outlier.
- Persistence is never carried across an episode gap or a window boundary. A whole-run
  multi-track pattern whose tracks genuinely need fixes from more than one episode to reach
  `clone_min_track_fixes` is now reported as a `split_patterns` record (`censored_by_episode_gap`,
  bound to the run's `source_snapshot`) rather than as a candidate or silently dropped — this
  landed with PR #46. A pattern already fully observable inside a single episode gets no split
  record. Separately, a cross-gap pair may still report nothing on the speed path if its
  clock-bounded speed stays under the review threshold (a gap long enough to split an episode
  often makes that speed low), so a split can still be silent on that one path even though the
  split_patterns record now covers the multi-track side. Across a window boundary there is still
  no cross-window state; when the caller declares the window, records near its edges are flagged
  `left_censored`/`right_censored` and edge episodes are counted.
- A GS-05 conflict flag that disagrees with the recomputed one stops the run.
- Static-identity churn is not evaluated from provider-corrected fields.

---

## 5.3 Results — Q3

**Status: a complete, cluster-verified one-day run exists.** GS-08 ran end-to-end on Spark/YARN
against a copy of GS-05's published generation's positions under `/tmp`, bound to the published
snapshot (`99d28685…`), and its output has not yet been reviewed by a second pass (that review is
GS-10/GS-15 scope). Dev-month and year-wide Q3 results have not been run.

### Full-day run (2024-01-02, /tmp copy bound to the published silver snapshot, YARN)

Command: `scripts/run_gs08_silver_yarn.sh` against `hdfs:///tmp/ghost-ships-share-sn4272-vv2466-2024-01-02/positions` — a `/tmp` copy of GS-05's published `silver/positions` generation for
2024-01-02, not the durable published path itself, but bound to that generation's snapshot
(`99d28685…`, the same one recorded in `docs/gs05_publish_silver_day_run.json`), so its bytes are
the reviewed day's (`--deploy-mode client`). YARN application
`application_1788279331828_16639`, status FINISHED/SUCCEEDED (independently confirmed via
`yarn application -status`). Receipt: `docs/gs08_silver_day_yarn_run.json`
(code `5d66e8151b1a6fc59407e36dd90bbd0b81368857`, config hash `3679e07baafc8c21`).

| Measure | Value |
|---|---|
| Positions read / MMSIs | 7,292,731 / 15,123 |
| Duplicate groups | 185 |
| Same-time conflict groups | 18 |
| Positive-`dt` point pairs evaluated | 7,277,440 |
| Speed edges `exceeds_review_threshold` / `clock_sensitive` | 1,374 / 34 |
| `isolated_jump` | 28 |
| Episodes | 104,344 (0 left-censored, 0 right-censored — no window declared on this run) |
| Multi-track records (persistent candidates) | 132 (22) |
| `split_patterns` (censored by episode gap) | 10 |

**Reading it.** This is one real calendar day, full extent (every MMSI reporting that day, not a
bounding box), with every count reconciled by the detector's own fail-closed checks (a GS-05
`same_time_conflict` flag that disagreed with the recomputed value would have stopped the run;
it did not). The 22 persistent candidates and 10 split-pattern records are review items for
GS-10's holdout process, not findings of spoofing or intent. Thresholds (`teleport_max_knots`,
episode/clock-tolerance parameters) remain provisional and uncalibrated, as stated above — these
counts will move once GS-10 freezes and runs a calibration pass. The 0/0 left/right-censored counts above are a consequence of declaring no window on this run, not a property of the detector: a declared window (as the full-day script supports) would move both counts off zero wherever an episode sits near its edge.

### Prefix probe (2024-01-01, first 200,000 rows) — early sanity check, superseded

Kept here only as a before/after sanity comparison, not as the reported result (the full-day
run above is the evidence of record for §5.3):

| Measure | Value |
|---|---|
| Positions / MMSIs | 200,000 / 11,419 |
| Duplicate groups / same-time conflict groups | 0 / 0 |
| Positive-dt point pairs evaluated | 188,581 |
| Speed edges `exceeds_review_threshold` / `clock_sensitive` | 37 / 0 |
| `isolated_jump` | 2 |
| Persistence episodes | 13,410 |
| Multi-track records (persistent candidates) | 6 (3) |

The prefix covers under an hour of a different day (2024-01-01), so its counts are not a daily
rate and are not directly comparable to the full-day figures above.

### Dev-window data share to T5 (GS-10/GS-11 inputs)

A bounded one-hour slice of the full-day run (`[2024-01-02T00:00:00Z, 2024-01-02T01:00:00Z)`),
plus a matching GS-05 silver-position packet, is prepared by `scripts/gs08_dev_window_slice.py`
and `scripts/gs11_dev_window_packet.py` for private HDFS/ACL sharing with T5, per
`docs/gs08_dev_window_share.md`. **The specific event and position counts for that slice are not
recorded here or anywhere else committed to the repository:** the scripts emit a receipt only
when actually run against the private per-vessel events on the cluster, and that run has not
been committed as a receipt, so no breakdown is reported. This is dev-window data for building
the evaluation protocol, not itself a Q3 reported result.

### Not yet run (owed for the full Q3 deliverable)

| Result | Status |
|---|---|
| Dev month 2024-01 (the course minimum) | Not run; needs the month's files and PO approval for the download/cluster use |
| Year-wide inconsistency rates | Not run; depends on GS-13 capacity approval (met) and GS-14's full 2024 execution |
| Unknown fractions, holdout-reviewed outcomes | Not computed; need GS-10's frozen evaluation protocol |
| Threshold calibration / sensitivity sweeps | Not run; thresholds stay provisional until GS-10 opens a calibration slice (see `docs/thresholds.md`) |
| Reviewed examples for the demo (jump arithmetic, a same-time conflict) | Not yet selected from the full-day run; per-vessel events stay private on the cluster and are not committed, so a demo example is pulled live, not checked into this file |
