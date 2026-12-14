# Report draft — Section 8: Limitations, next steps, per-member contributions

**Draft, not final.** Section 8 in the report skeleton (`docs/course_alignment.md` §5) is a
joint section ("owners: all"), not a single team's. This draft is started by T3 (Vaishnavi
Rathod) so the structure exists; T1/T2/T4/T5 should fill in their own limitations/next-steps
bullets and contribution rows rather than have them guessed here. Every claim below traces to
a committed artifact; nothing here declares GS-10, GS-14 or GS-17 complete while they remain
open on `docs/tasks.json`.

---

## 8.1 Limitations

### Project-wide

- **Scope.** One calendar year (2024), one country's AIS release (NOAA/MarineCadastre), with
  one-minute message filtering already applied upstream — raw broadcast frequency, and any
  duplicate or conflict present in unfiltered reception, is not recoverable from this source.
  Alaska is excluded from the US scope to match NOAA's own release.
- **Identity corrections.** Static vessel fields (name, IMO, call sign, type) are NOAA/BOEM's
  AVID-corrected values, not raw broadcast values; every vessel is labelled
  `provider_modified_possible` and raw identity churn cannot be recovered from this source
  (GS-08).
- **Thresholds, project-wide.** Every detector's thresholds (`teleport_max_knots`,
  `identity_clock_tolerance_seconds`, the gap/coverage windows, the close-pair tolerance) are
  documented as "unvalidated starting points, not physical laws or learned probabilities"
  (`docs/thresholds.md`). As of this draft, no detector's thresholds have been calibrated
  against a holdout review — that calibration is GS-10's scope and has not yet run.
- **Candidates are not findings.** Across all three anomaly detectors (gaps, close pairs,
  identity/position), a flagged event is evidence for human review, never proof of intent,
  spoofing, a second transmitter, a cloned hull or a physical transfer.

### Per detector / component

- **GS-06 (coverage gaps, Q1):** the real runs to date cover one pilot day and one dev-month
  (February 2024, NY Bight) from raw files, plus one published silver day via the lake reader;
  no full-year run, no multi-region run, and thresholds untested against holdout.
- **GS-07 (close pairs, Q2):** one real day and region (2024-01-02, NY Bight) via the GS-05
  silver reader; port context stays `unknown` since the GS-03 Principal Ports layer is not yet
  wired in, so long slow contacts may simply be berthed or anchored vessels; results are not
  yet surfaced in the review UI.
- **GS-08 (identity/position evidence, Q3 — T3):** one real full day (2024-01-02) run on
  Spark/YARN (7,292,731 positions, 15,123 MMSIs); no multi-day or full-year run yet; no second
  review pass on the 22 persistent candidates / 10 split-pattern records; cross-window state is
  flags only (no state carries across a declared window boundary — that is GS-09's scope); no
  class-sensitive thresholds (a fast patrol boat and a bulk carrier share the same speed
  threshold today).
- **GS-09 (replay state):** one event-time hour of one real day replayed; the file-replay
  engine has no GS-06 coverage/baseline classification wired in yet, so no `final`/`censored`
  event has been emitted from real data; this is historical replay, not a live feed.
- **GS-04 (GFW comparability):** access is proven and one bounded sample is checked (5 of 5
  sampled MMSI↔`ssvid` identity matches); GFW is external agreement, not ground truth, and has
  no counterpart at all for Q3's speed/conflict evidence; port-visit matching needs a
  region-filtered re-walk that has not run.
- **Review UI:** U0–U1 (synthetic fixtures, the GS-06 pilot map) are built and wired to real
  pilot data; GS-07 and GS-08 events are produced but not yet drawn on any UI view; the
  reviewer workspace, replay console and demo build (U2–U4) are in progress, not complete, as
  of this draft (`docs/tasks.json`, GS-17).
- **Infrastructure:** the HDFS atomic-publish backend proves single-process lock mutual
  exclusion and crash/recovery, but true simultaneous multi-host lock contention and a
  crashed holder's stale-lock reclaim are unproven; a pre-submit read-back hash does not
  prove the exact bytes a later worker streams.

## 8.2 What we would do next

1. **Freeze and run the GS-10 evaluation protocol**, including a threshold-calibration pass on
   a held-out slice, before citing any detector's counts as tuned rather than provisional.
2. **Execute and reconcile the full 2024 release (GS-14)** once GS-10 is frozen, so Q1/Q2/Q3
   results move from single-day/single-month snapshots to year-wide rates with proper
   censoring accounting.
3. **Finish the UI ladder (GS-17)**, wiring GS-07 and GS-08 events into the reviewer workspace
   so candidates can actually be triaged where the project's own review process expects them.
4. **Class-sensitive and calibrated thresholds** for GS-08 (vessel-type-aware speed limits)
   and a versioned GS-05 event schema, instead of today's single global threshold set.
5. **Wire GS-03's Principal Ports layer into GS-07** so proximity candidates can be
   distinguished from ordinary berthed/anchored dwell time.
6. **A live GFW encounter-partner lookup and a region-filtered port-visit walk**, to extend
   Q5 comparability beyond the current bounded sample.
7. **Multi-host lock contention testing** for the HDFS publication backend, closing the one
   concurrency scenario the current proof doesn't cover.

## 8.3 Per-member contribution statement

*Each member should confirm/edit their own row. T3's row is filled in below from committed
work; other rows are placeholders for T1/T2/T4/T5 to complete themselves, not written on
their behalf.*

| Member | Role | Contributions (this draft) |
|---|---|---|
| Vaishnavi Rathod | T3 | GS-04: built and ran the GFW access/comparability probe (client, acceptance run, comparability analysis per question). GS-08: designed and implemented the identity/position evidence detector (pure-Python reference + MMSI-partitioned Spark path), ran it end-to-end on real NOAA data on the NYU YARN cluster (full 2024-01-02 day: 7,292,731 positions, 15,123 MMSIs), and reconciled every count against the detector's own fail-closed checks. Built and shared bounded dev-window data (GS-08 events slice + GS-05 position packet) with T5 for GS-10/GS-11 development, over an HDFS ACL. Authored report sections 4.3/5.3 (Q3 method and results) and T3's parts of 5.5/7 (GFW comparability, Q3 confounds and threats to validity). Drafted this section-8 skeleton. GS-15 (holdout review of GS-08 once GS-10 lands, final report assembly, and the Q3 demo slot) in progress. |
| _(name)_ | T1 | _to fill in — GS-03, GS-06, GS-14_ |
| _(name)_ | T2 | _to fill in — GS-07, GS-12, GS-17_ |
| _(name)_ | T4 | _to fill in — GS-00/01, GS-05, GS-09, GS-13_ |
| _(name)_ | T5 | _to fill in — GS-02, GS-10, GS-11, GS-16_ |
