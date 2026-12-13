# Threshold hypotheses and boundary semantics

All thresholds are **unvalidated starting points**, not physical laws or learned
probabilities. Change config and this document together; freeze before holdout.
The detailed algorithms, censoring rules and scientific limits are in `../PLAN.md`.
No helper alone is a complete detector. Bounded real-data pilots exist (see q1_coverage_gaps.md);
no threshold here has been calibrated or frozen.
Gap duration uses all usable MMSI/time receipts, including bad-coordinate reports;
position QC must not manufacture silence. Detector promotion remains BLOCKED while
`promotion_min_adjudicable` or `promotion_max_interval_width` are unset. GS-10 fixes
these evidence-sufficiency criteria before opening holdout labels.

| Config / measure | Initial definition | Calibration and failure checks |
|---|---|---|
| `dark_gap_min_minutes` | strictly > 60 min between valid successive observations | Sweep 30/60/120 min; class/region-specific cadence; no claim of deliberate shutdown |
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
| identity churn | > 5 normalized name/type identities per year; disabled by default | Provider correction and legitimate reassignment limit interpretability; no raw-churn claim |
| composite | disabled; experimental weights 0.4 / 0.3 / 0.3 | Not probability; missing required inputs -> unknown, never zero |
| stream watermark | 15 min allowed-lateness hypothesis | Idle input, late/reordered data, restart and finite-state tests; not a latency SLA |
| processing target | <= 60 s from sufficient evidence ingestion/timer to sink ack | Acquisition and finalization delay are reported separately |
| GFW comparison | exact participant set; interval compatibility with 15-min tolerance; <= 10 km | One-to-one matches; ambiguity excluded; no reference overlap -> N/A; compare stricter tolerances |
| `h3_resolution` | 7, provisional and **not read by GS-07** | **Not read by GS-07** (PO decision on #8): GS-07 uses an equivalent conservative cover (latitude bands, longitude cells and time bins, then exact haversine distance) with brute-force parity, as `docs/silver_positions_contract.md` allows. The key is annotated, not removed, because another lane may read it. H3 grid hops are not metre distances, so an H3 cover would still need the exact-distance step |
| `encounter_silver_max_rows` | GS-07 one-day silver reader collects at most 1,000,000 positions after the study-box and speed filters | Execution budget, not a detector threshold: the pure-Python reference runs on the Spark driver, so the collected set is bounded. Over the cap the whole day fails with no partial result; it never truncates or samples. Sized well above a regional day: the GS-06 pilot kept 228,933–268,979 receipts per day for its NY Bight focal vessels (`docs/q1_pilot_summary.json`), a comparable but not identical selection; the first GS-07 run will record the real count |
| `encounter_parity_max_fixes` | GS-07 brute-force parity window holds at most 20,000 fixes | Execution budget for the all-pairs oracle (about 2 x 10^8 pair checks at the cap). A busier window fails closed and a shorter window must be chosen; the oracle is never sampled |
| `ui_max_events` | U1 snapshot loads at most 500 evaluation-day events, in (window_start, id) order | Display budget (ui_plan rule 8), not a detector threshold: truncation is stated in the banner and manifest, never silent; the 2024-02-05 pilot day has 217 events, under the cap |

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
