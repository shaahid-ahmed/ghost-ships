# Report draft — GFW access, comparability and Q3 confounds (sections 5.5 and 7, T3 parts)

**Draft, not final.** These are T3's parts of sections 5.5 and 7 in the report skeleton
([course_alignment.md §5](../course_alignment.md)); T5 owns the scale study and the holdout
review. Figures come from the GS-04 record `docs/gfw_probe.md` and its pinned acceptance
summary `docs/gfw_probe_acceptance_summary.json` (SHA-256 `166953b1…2071279`, pinned by
`tests/test_gfw_probe.py`). Both are in this revision since the GS-04 close PR #38 merged;
every GFW figure below was rechecked against them after that merge. Global Fishing Watch data are used under GFW's
terms and attributed to Global Fishing Watch wherever they appear; raw responses are not
redistributed.

---

## 5.5 (T3 part) — Global Fishing Watch access and comparability

### Why GFW, and what it is not

Global Fishing Watch (GFW) publishes event datasets derived from AIS with its own algorithms.
It is the only readily available external source for two of our questions. It is **not ground
truth**: absence of an event in GFW is not a negative label, and disagreement with GFW is not a
false positive. Agreement with GFW is external agreement, not validation of intent.

### Access (GS-04, completed; PR #38 merged)

A stdlib client queries the GFW v3 API with a token from the process environment. Datasets are
pinned to version v5.0 and every response page must report exactly the requested dataset and
version. Paging fails closed: stable totals, contiguous offsets, no skipped ranges, and a
finished walk must equal the reported total.

Acceptance run, 2026-12-08 03:34 UTC (`--tiny`, window 2024-01-01, client commit `c8f88d3`,
clean tree; aggregate summary pinned by SHA-256 in the repository):

| Check | Gaps (AIS off) | Encounters | Vessel identity |
|---|---|---|---|
| Dataset reported on every page | exactly `public-global-gaps-events:v5.0` | exactly `public-global-encounters-events:v5.0` | exactly `public-global-vessel-identity:v5.0` |
| Events overlapping 2024-01-01 / fetched | 8,711 / 6 | 3,082 / 6 | 5 searches, each complete |
| Duplicate or missing IDs | 0 | 0 | 0 |
| NOAA → GFW dated identity match (5 sampled MMSIs) | — | — | 5 of 5 |

The `--tiny` walk is a bounded sample by design. 5 of 5 dated matches shows the
MMSI ↔ GFW `ssvid` mapping is usable for broadcasting vessels; it is not a match rate.

An earlier full walk (2026-11-28, window 2024-01-01..03, client before the review fixes)
completed for gaps (11,611 events) and encounters (9,394); port visits stopped at the page cap
(20,000 of 1,078,333, 1.9 %). GFW tagged 42 gap events with US EEZ identifiers (10 mainland,
32 Hawaii; 25 of them gear) and 2 encounters. These labels come from each event's mean point,
so they are "events GFW labels US", not verified US-water tracks. The US scope is EEZ 8456 and
8453 only; Alaska is excluded to match the NOAA release.

### Comparability per question

| Our question | Closest GFW product | Comparable? |
|---|---|---|
| Q1 coverage-qualified gaps | `public-global-gaps-events` ("AIS off") | **Partially.** GFW's classification uses satellite-reception variables that the terrestrial NOAA release does not have, and GFW gaps in the probed window are long (median about 54 days among US-tagged events, old-client run) while ours start at 60 min. Matching does not reproduce GFW's rule |
| Q2 close pairs | `public-global-encounters-events` | **Partially.** Fishing-related pair types only; both participants must be matched |
| Q3 identity/position | none | **No GFW counterpart** for implied-speed jumps or same-time conflicts; Q3 has no external comparison |

### Consequences for the evaluation (GS-10, owned by T5)

- Report GFW availability per question; an empty comparable overlap is `not_applicable`,
  never 0 % agreement.
- Exclude gear from vessel comparisons; compare time intervals, not start times; require a
  dated identity match to link MMSI and `ssvid`.
- Port visits need a region-filtered complete walk before any use.

### Not yet run

A full re-walk with the fixed client, a live encounter-partner lookup, a larger identity
sample and any matching against our detector outputs. Matching belongs to GS-10.

---

## 7 (T3 part) — Threats to validity

### GFW eligible subset

- **Different inputs.** GFW combines terrestrial and satellite AIS; NOAA's release is
  terrestrial, US-only, filtered to one-minute intervals and identity-corrected. The two can
  disagree because they saw different messages.
- **Different definitions.** GFW's gap and encounter rules are its own; agreement measures
  overlap between two algorithms, not correctness of either.
- **Selection.** Only the eligible subset (US-scoped, comparable event types, vessels not
  gear, dated identity links) can be compared; results do not generalise beyond it.
- **Labels by mean point.** GFW's EEZ tag reflects an event's mean position; a US-tagged event
  can lie partly outside US waters and vice versa.

### Q3 identity confounds

Each Q3 pattern has ordinary explanations that must be considered before any review label:

| Pattern | Plausible ordinary explanations |
|---|---|
| Single implied-speed jump | GPS multipath or a bad fix; receiver or relay position errors |
| Speed excess only at short `dt` | Timestamp rounding or receiver clock offset (reported as `clock_sensitive`) |
| Same-time conflict | Two transmitters configured with the same MMSI; reception of the same MMSI by different stations with different timing; data processing artefacts |
| Persistent multi-track pattern | Shared, default or misconfigured MMSIs; legitimate reassignment of an MMSI; separate vessels reporting under one identifier |
| Several names per MMSI | Provider (AVID) corrections, renames, ownership changes, data-entry variants |

### Source and processing limits that bias Q3

- **One-minute filtering.** NOAA publishes a filtered subset, not every broadcast. Duplicates
  and same-time conflicts present in raw reception may have been removed, so absence of a
  duplicate or conflict in this release is not evidence that none was broadcast. Filtering can
  also change speed edges **in either direction**, because the detector compares consecutive
  *retained* reports. Example with the provisional 1 s clock tolerance and 50 kn threshold:
  reports 70 m apart at t = 0, 1, 2 s give two lower-bound speeds of about 45.4 kn (below the
  threshold), but if the middle report is removed, 140 m over 2 s gives about 68.0 kn (above
  it). Q3 counts are therefore neither lower nor upper bounds on broadcast behaviour.
- **Provider identity corrections.** Static fields are post-correction values, so raw
  broadcast churn is not identifiable from this source.
- **Thresholds are unvalidated.** All Q3 settings are provisional and uncalibrated; results
  must be read with their sensitivity analysis once it exists.
- **Episode and window boundaries.** Persistence resets at gaps longer than the episode gap
  and at window edges. Since PR #46, a long or interrupted pattern split so that each episode
  has a single track is reported as a `split_patterns` record (`censored_by_episode_gap`)
  rather than silently dropped; declaring the window also flags records near its edges
  `left_censored`/`right_censored`. A cross-gap speed edge can still be silent if its
  clock-bounded speed stays under the review threshold, and there is still no cross-window
  state, so this still under-reports some persistent patterns, just not as completely as
  before #46.
- **Provenance.** Until GS-05 binds rows to a verified lake, input checks are shape checks
  only.
