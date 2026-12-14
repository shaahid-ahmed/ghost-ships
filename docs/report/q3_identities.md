# Report draft — Q3 identities (sections 4 and 5.3, owner T3)

**Draft, not final.** Section numbering follows the report skeleton in
[course_alignment.md §5](../course_alignment.md). Every number here must come from a committed
artifact or a recorded run; anything not yet run says so.

> **PR #39 merged.** The GS-08 method, code, design record (`docs/q3_identity_evidence.md`)
> and probe script (`scripts/identity_evidence_probe.py`) are present in this revision; PR #46
> (split-censoring/event_id) has since merged too, so boundary-censored multi-track output
> (`split_patterns`, `censored_by_episode_gap`, `left_censored`/`right_censored`) is also
> implemented, not just proposed. The prefix-probe figures below are still the author-reported
> values from PR #39's review; they have not been independently re-run from this revision
> (no raw archive access from this checkout) and should be re-verified against a real run
> before citing them as final. Update again when full-day and dev-month runs exist.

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

**Status: only a bounded prefix probe exists.** No full-day, dev-month or full-year Q3 result
has been produced, and none of the counts below has been reviewed.

### Prefix probe (2024-01-01, first 200,000 rows)

Command (now present in this revision):
`python3 scripts/identity_evidence_probe.py --date 2024-01-01 --max-rows 200000`.
Input: the first 200,000 data rows of `ais-2024-01-01.csv.zst` (00:00:00–00:47:13 UTC), whose
SHA-256 matches the latest validated GS-02 manifest entry. The snapshot is the archive digest,
not a verified input set. Author-reported figures recorded in PR #39 after its second
review fix; the command above is runnable from this revision but has not been re-run here to reverify them (no raw archive on this checkout).

| Measure | Value |
|---|---|
| Positions / MMSIs | 200,000 / 11,419 |
| Duplicate groups / same-time conflict groups | 0 / 0 |
| Positive-dt point pairs evaluated | 188,581 |
| Speed edges `exceeds_review_threshold` / `clock_sensitive` | 37 / 0 |
| `isolated_jump` | 2 |
| Persistence episodes | 13,410 |
| Multi-track records (persistent candidates) | 6 (3) |
| MMSIs with more than one original vessel name | 0 |
| Static-identity churn | `not_evaluated` (disabled) |

**Reading it.** The prefix covers under an hour, so tracks are cut at its end and none of these
counts is a daily rate. Zero duplicates and zero same-time conflicts in this slice says nothing
about a full day. The 3 persistent candidates are review items, not findings.

### Not yet run (owed for the minimum Q3 deliverable)

| Result | Status |
|---|---|
| Full day 2024-01-01 | Not run. A partitioned full-day path exists on a work-in-progress branch; the run is pending |
| Dev month 2024-01 (the course minimum) | Not run; needs the month's files and PO approval for the download/cluster use |
| Year-wide inconsistency rates | Not run; depends on GS-13 capacity approval and GS-14 |
| Unknown fractions and intervals | Not computed; need the GS-10 review protocol |
| Reviewed examples for the demo (jump arithmetic, a same-time conflict) | Not selected |
