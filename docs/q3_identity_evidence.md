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
`duplicate_multiplicity`). The GS-05 conflict flag is recomputed per MMSI/second; any
disagreement raises instead of guessing. Input is bounded by `max_records`; exceeding it
returns nothing.

## Three separate paths

| Path | Rule | Output | Never |
|---|---|---|---|
| Duplicate | same MMSI, same second, same point (also when other points share that second) | `duplicates`: physical row keys, each row's GS-05 exact raw multiplicity, `in_conflict_group` | a speed, or dropping a physical row |
| Same-time conflict | same MMSI, same second, different points | `conflicts`: max separation and, per distinct position, its row count, row keys and exact raw multiplicities | a speed (no infinite-speed travel), a chosen winner |
| Positive elapsed time | consecutive distinct report seconds of one MMSI, every point pair | `speed_edges` with nominal speed and a clock-bounded lower bound | a pair with `dt <= 0` |

Speed edges: nominal = distance / dt. Lower bound = distance / (dt + 2 x
`identity_clock_tolerance_seconds`), i.e. both stamps may be off by the tolerance.
Lower bound above `teleport_max_knots` -> `exceeds_review_threshold`; nominal above but lower
bound not -> `clock_sensitive` (reported, not an outlier); otherwise counted only. An edge
touching a conflicting second is marked `endpoint_conflict`.

## Persistence (multi-track candidates)

Distinct points are assigned in time order to the existing track whose last point they can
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

## Tests

`tests/test_identity_evidence.py` (31 tests; the first 27 were written and observed failing
before the module existed, the PR #39 review tests before their fixes) builds fixtures through the real GS-05 adapter and `project_evidence`: exact
duplicates, same point with different fields, far and tiny same-time conflicts, positive-dt
jumps, a plausible 30 kn vessel, one-second jitter (`clock_sensitive`; an outlier only with
zero tolerance), out-of-order jittered stamps, a single bad fix, fast and slow alternation,
repeated same-time conflicts (0 switches, 3 co-present seconds), two co-present seconds
(not enough), switches counted only between single-track seconds, too few switches,
duplicates inside a conflict second, input-order invariance, fail-closed contract
violations, the record bound, config mapping and static-identity limits.

## Bounded real-data prefix probe (2024-01-01)

```bash
python3 scripts/identity_evidence_probe.py --date 2024-01-01 --max-rows 200000
```

Run 2026-12-07 on the local Cowork VM (Python 3.10.12) against the archive whose SHA-256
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
| multi-track records (persistent candidates) | 7 (3) |
| MMSIs with more than one original vessel name | 0 |
| churn status | `not_evaluated` (disabled) |

Wall time 23.8 s, peak RSS about 1.4 GB. These are prefix counts with provisional
thresholds, not a day, month or year rate, and not reviewed. No vessel identifiers are
recorded here.

## Remaining for GS-08

- Read persisted `silver/positions` once GS-05 publishes it; full-day and multi-day runs.
- Cross-window track/conflict state (with GS-09), and chunk-size parity tests.
- Spark implementation with exact parity to this reference.
- Class-sensitive speed thresholds and the sweeps listed in [thresholds.md](thresholds.md);
  thresholds stay provisional until frozen on calibration slices (GS-10).
- Stable event IDs and the versioned event schema (GS-05 event contract).
