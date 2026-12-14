# Threshold hypotheses and boundary semantics

All thresholds are **unvalidated starting points**, not physical laws or learned
probabilities. Change config and this document together; freeze before holdout.
The detailed algorithms, censoring rules and scientific limits are in `../PLAN.md`.
No helper alone is a complete detector. Bounded real-data pilots exist (see q1_coverage_gaps.md);
no threshold here has been calibrated or frozen.
Gap duration uses all usable MMSI/time receipts, including bad-coordinate reports;
position QC must not manufacture silence. By PO decision on #11, GS-10's
predeclared promotion/usefulness gate is `promotion_min_adjudicable: 40` and
`promotion_max_interval_width: 0.30`, applied separately to each detector's
flagged and unflagged 50-case holdout draw (95% interval on the 0–1 proportion
scale). Holdout remains unopened until eligible Mar–Dec frames are built and the
team approves each manifest fingerprint in `docs/gs10_approved_manifests.json`
via a reviewed PR (PO delegation on #11).

| Config / measure | Initial definition | Calibration and failure checks |
|---|---|---|
| `dark_gap_min_minutes` | strictly > 60 min between valid successive observations | Sweep 30/60/120 min; class/region-specific cadence; no claim of deliberate shutdown. The 30-minute U2 control re-run of February (PO release on #11) is an approved non-default analysis at config hash `103f1a7a9ad134a5`; its strata are never pooled with the 60-minute strata, and the default stays 60 |
| `dark_gap_max_review_hours` | <= 24 h for ordinary review; longer retained as unknown/long-gap | No silent truncation; crossing horizon emits censoring evidence |
| coverage neighborhoods | 10 km endpoints; <= 10 km endpoint separation | Distant endpoints cannot locate the missing vessel; retained as unknown |
| coverage peers | >= 5 **distinct other** MMSIs per 15-min bin in >= 80% of bins | Exact focal exclusion, repeated messages from one peer, sparse traffic and simultaneous outage controls |
| `coverage_grid_cell_deg` | **Provisional grid-demo parameter (PO, PR #32):** 0.1 deg x 0.1 deg lat/lon cells (about 11 x 8.5 km at 40 N) for the distinct-vessel grid, with `coverage_bin_minutes` bins | Not calibrated Q1 coverage evidence and not a replacement for GS-07's conservative spatial cover; cell = floor(value / size) in exact decimal arithmetic on the coordinate text (40.8 -> 408, -74.05 -> -741); exact MapReduce/Spark parity |
| baseline | trailing 28 days, >= 4 comparable windows, observed/baseline >= 0.50 | Earlier data only; missing or zero denominator -> unknown, not supported or outage |
| encounter geometry | <= 500 m, both valid SOG <= 1 kn | Sweep 250/500/1000 m and 0.5/1/2 kn; include cell/time boundaries |
| temporal support | report separation <= 60 s; contact gaps <= 5 min; sampled span >= 2 h | Sweep temporal tolerance; exact threshold tests; break on unsupported intervals |
| port context | >= 10 km from listed port points | Sensitivity 5/10/20 km; WPI is not an anchorage oracle; unknown context stays visible |
| implied speed | > 50 kn with positive elapsed time only | Sweep 30/50/80 kn and vessel classes; bad fix vs persistent track inconsistency |
| clone candidate | separation >= 50,000 m, absolute time difference <= 10 min | Same-time identical fix -> duplicate; separated fixes -> conflict, not infinite-speed travel |
| `identity_clock_tolerance_seconds` | 1 s per timestamp (**provisional, GS-08**): implied speed is also computed with `dt + 2 x tolerance`; only that lower bound above `teleport_max_knots` is `exceeds_review_threshold`, a nominal-only excess is `clock_sensitive` | NOAA `base_date_time` has 1 s resolution; larger receiver clock offsets are not covered. Sweep 0/1/5 s; report the `clock_sensitive` count |
| `clone_min_track_fixes`, `clone_min_alternations` | **Provisional, GS-08:** multi-track candidate needs >= 2 greedy speed-consistent tracks with >= 3 fixes each, persistence per second (>= 2 switches between seconds where exactly one of them reports, or >= 3 seconds where several report at once), and >= 1 cross-track pair inside the clone window/separation | A one-fix excursion is an `isolated_jump` (consistent with a bad fix). Sweep 2-5 fixes; window boundaries can split persistence (no cross-window state yet) |
| `identity_episode_max_gap_minutes` | 10 min (**provisional, GS-08**): persistence (tracks, switches, co-presence, isolated jumps) is evaluated within episodes of one MMSI's valid-position reports and resets after a longer silence | A return after a longer gap is a new episode, never extra persistence. Sweep 5/10/30 min. A multi-track pattern whose whole-run tracks genuinely need fixes from more than one episode is reported as `censored_by_episode_gap` (never a candidate), but a pattern already observable inside a single episode is not flagged as split. Separately, the cross-gap pair is evaluated on the positive-dt speed path and may be reported as `exceeds_review_threshold`, as `clock_sensitive` (nominal speed over the threshold, clock-bounded lower bound not), or not reported at all if neither crosses it -- so the split can be entirely silent, not just edge-only. The same two reports in separate windows carry no state and leave no edge, no evaluated pair and no split record either; window-boundary cuts are never flagged. Boundary-censored output is not implemented |
| identity churn | > 5 normalized name/type identities per year; disabled by default | Provider correction and legitimate reassignment limit interpretability; no raw-churn claim |
| composite | disabled; experimental weights 0.4 / 0.3 / 0.3 | Not probability; missing required inputs -> unknown, never zero |
| stream watermark | 15 min allowed-lateness hypothesis | Idle input, late/reordered data, restart and finite-state tests; not a latency SLA |
| processing target | <= 60 s from sufficient evidence ingestion/timer to sink ack | Acquisition and finalization delay are reported separately |
| GFW comparison | exact participant set; interval compatibility with 15-min tolerance; <= 10 km | One-to-one matches; ambiguity excluded; no reference overlap -> N/A; compare stricter tolerances |
| `h3_resolution` | 7, provisional and **not read by GS-07** | **Not read by GS-07** (PO decision on #8): GS-07 uses an equivalent conservative cover (latitude bands, longitude cells and time bins, then exact haversine distance) with brute-force parity, as `docs/silver_positions_contract.md` allows. The key is annotated, not removed, because another lane may read it. H3 grid hops are not metre distances, so an H3 cover would still need the exact-distance step |
| `encounter_silver_max_rows` | GS-07 one-day silver reader collects at most 1,000,000 positions after the study-box and speed filters | Execution budget, not a detector threshold: the pure-Python reference runs on the Spark driver, so the collected set is bounded. Over the cap the whole day fails with no partial result; it never truncates or samples. Sized well above a regional day: the GS-06 pilot kept 228,933–268,979 receipts per day for its NY Bight focal vessels (`docs/q1_pilot_summary.json`), a comparable but not identical selection; the first GS-07 run will record the real count |
| `encounter_parity_max_fixes` | GS-07 brute-force parity window holds at most 20,000 fixes | Execution budget for the all-pairs oracle (about 2 x 10^8 pair checks at the cap). A busier window fails closed and a shorter window must be chosen; the oracle is never sampled |
| `identity_silver_max_rows` | GS-08 one-day silver reader collects at most 11,000,000 positions, unfiltered (no box/speed filter, unlike GS-07) | Execution budget, not a detector threshold: over the cap the whole day fails with no partial result; it never truncates or samples. Sized above the measured seasonal peak in `docs/gs13_capacity_projection.json` (7,292,731 Jan 2 / 8,498,228 Apr 15 / 9,842,280 Jul 15 / 8,290,061 Oct 15), with headroom above the Jul 15 peak for an unmeasured day. Read once from `config.yaml` by both `scripts/gs08_silver_day.py` and `scripts/run_gs08_silver_yarn.sh`, so the two cannot carry different defaults (the shape GS-07's `encounter_silver_max_rows` already uses) |
| `ui_max_events` | U1 snapshot loads at most 500 evaluation-day events, in (window_start, id) order | Display budget (ui_plan rule 8), not a detector threshold: truncation is stated in the banner and manifest, never silent; the 2024-02-05 pilot day has 217 events, under the cap. The GS-17 close-pair map (U2 slice) uses the same value as its per-page marker cap: every segment of the day is loaded and counted, at most 500 are drawn at a time, with paging (2024-01-02 has 494 `candidate` segments, so the default view fits on one page) |
| `review_unit_gap_minutes` | GS-10 review units: one vessel's GS-06 gaps, or one unordered pair's GS-07 segments, join while each next record starts <= 60 min after the previous one ends (agreed on #11 by T1, T2 and T5; shared config pending PO approval) | Evaluation grouping, not a detector threshold: it changes what a reviewer sees as one case, never a detector status. Sensitivity on the reviewed GS-07 day 2024-01-02 (committed code, `docs/gs07_review_frame_2024-01-02.json` at 60 min): 30 min -> 5,402 units (415 flagged), 60 min -> 4,556 (410), 120 min -> 3,682 (407); GS-06 February (committed code, `docs/gs06_review_frame_2024-02.json` at 60 min; units that start on a February day): 30 min -> 3,615 units (2,846 flagged), 60 min -> 3,350 (2,691), 120 min -> 2,946 (2,398). Fixed before any holdout review |
| `review_stationary_max_km` | GS-10 review strata for GS-06: a review unit's `supported` gaps count as `stationary` when every one has its two endpoints at most 0.1 km apart, else `moving` (proposed on #11 by T1; approved by the PO on #97) | Evaluation stratum, not a detector threshold: it never changes a gap's status or coverage, only how review samples are spread. February (60 min units): 2,267 stationary and 424 moving flagged units; 3,020 of the 3,474 counted `supported` gaps are stationary, mostly harbour traffic, so without this split a sample would be almost all moored vessels. Fixed before any holdout review |
| `promotion_min_adjudicable`, `promotion_max_interval_width` | `40` adjudicable cases and `0.30` max 95% interval width on the 0–1 proportion scale (PO decision on #11) | Applied separately to each detector's planned 50-case flagged and unflagged holdout draws; fewer than 40 adjudicable cases or a wider interval blocks promotion. Frozen time split: calibration/development `[2024-01-01T00:00:00Z, 2024-03-01T00:00:00Z)`, untouched holdout `[2024-03-01T00:00:00Z, 2025-01-01T00:00:00Z)`, `unseen_vessels: true`, `sampling_seed: 2024`. Holdout remains unopened until eligible Mar–Dec frames exist and the PO approves each manifest fingerprint in `docs/gs10_approved_manifests.json` |

## Review protocol

Choose thresholds on calibration slices only, then freeze version/config/input hashes.
Holdout sampling and uncertainty rules are in PLAN section 7. Reviewers label observed
patterns, not intent. Report insufficient-evidence fractions instead of removing them
from the headline without disclosure. Never set a production gate to an arbitrary
precision target and then tune repeatedly on the same 50 examples until it passes.

| Detector | Frozen version | Reviewed holdout cases | Adjudicable support + interval | Unknown fraction |
|---|---|---|---|---|
| gaps | not frozen | not run | not measured | not measured |
| encounters | not frozen | not run | not measured | not measured |
| position/identity | not frozen | not run | not measured | not measured |
