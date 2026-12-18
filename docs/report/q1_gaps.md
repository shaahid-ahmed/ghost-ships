# Report draft — Q1 coverage-qualified gaps (sections 2, 4.1, 5.1 and 6, owner T1)

**Draft, not final.** Section numbering follows the report skeleton in
[course_alignment.md §5](../course_alignment.md). Every number below comes from a committed record
or a recorded run, and the record is named next to it. Results that do not exist yet say so.

**Question (Q1).** How many AIS gaps look intentional once receiver outages are removed?

**What Q1 can and cannot show.** Q1 finds *silences*: times when a vessel that had been reporting
stops being heard for more than an hour. It then asks whether the receivers around that vessel were
still hearing other ships during the silence. If they were, the silence is a `supported` gap
candidate: reception nearby was normal, so the gap is not explained by a receiver outage. That is
all it means. A `supported` gap is not evidence that the crew switched the transponder off, that
anything illegal happened, or that the vessel moved anywhere in particular. Ordinary causes (a
transponder turned off at the berth, low power, local shadowing, small craft) produce the same
pattern. When the evidence is too thin to tell, Q1 says `unknown` instead of guessing.

---

## 2 (T1 part) — Reference layers (GS-03)

Q1 does not use these layers in its decision. They are geographic context for reading Q1 results,
and are meant to feed Q2's port-context flag (GS-07), which does not use them yet. Record:
[reference_layers.json](../reference_layers.json), written from the files on disk by
`scripts/fetch_reference.py --report`; method and terms in [reference_layers.md](../reference_layers.md).
The files stay in the git-ignored `data/reference/`; the repository never redistributes them.

| Layer | Use | Status and measured version | Measured footprint (W, S, E, N) | Licence |
|---|---|---|---|---|
| USACE Principal Ports (BTS NTAD) | port context (substitute for WPI, PO-approved) | acquired; CY 2023, service data last edited 2026-07-14 | -166.77, 17.62, -64.51, 61.48 | publicly available without use restrictions; acknowledge USACE and BTS |
| NOAA OCM Anchorages | designated anchorages, a waiting/anchoring confound | acquired; 2023-10-25 (InPort publication date) | crosses the antimeridian (Guam to the Caribbean): 144.62, 13.44, -64.92, 60.67 | CC0 1.0 |
| Natural Earth 1:10m coastline | display only | acquired; 5.0.0-pre9 | global | public domain |
| Marine Regions World EEZ | map and report geography | acquired; v12 (2023-10-25) | global | CC BY 4.0, attribution required |
| NGA World Port Index | listed ports | **not acquired** (the NGA site was down, then stopped resolving) | — | public domain |

**Principal Ports in detail.** 150 port-limit polygons (448 rings, 550,394 vertices) for the 150
largest US ports by CY 2023 tonnage, fetched from the official BTS service in Web Mercator and
converted to WGS 84 with the exact spherical inverse. The fetch checks that it received the whole
layer, not just a valid-looking part: the feature IDs must be exactly the service's own ID list,
whose length must equal the service's count. Any error page, truncated set, wrong geometry type or
missing licence text stops the fetch, and nothing is published.

**What the layers cannot say.** Footprints and CRS are measured from the files, never filled from
memory. A position outside a layer's footprint, or a layer that was not acquired, gives `unknown`.
Being outside every listed port polygon or anchorage does **not** mean "far from port" or
"offshore": Principal Ports lists only the 150 largest US ports, and informal anchoring and
waiting areas are in no layer. These layers are also never a proxy for receiver coverage.

---

## 4.1 Method — coverage-qualified gaps (GS-06)

Design record: [q1_coverage_gaps.md](../q1_coverage_gaps.md). Thresholds:
`configs/config.yaml` (a missing key fails closed). Reference implementation:
`ghost_ships.detectors.coverage_gaps`; it is also the oracle that every other implementation must
match exactly.

### Input and provenance

Q1's runs so far read the raw NOAA daily files directly, because no multi-day window of the GS-05
lake (published silver tables) exists yet. A reader for the lake's `silver/heard_at` table is built
and was checked on the one day that is published (see "Lake reader on a real published day" in
5.1). Every raw file is bound to a SHA-256 before use. The Spark job hashes the exact
bytes each task parses and requires them to equal the spec's hash, both before detection and again
after the output is written. The run's `source_snapshot` is derived from those hashes, so two runs
on different inputs can never share event IDs.

### From receipts to gaps

1. **Heard points.** Every receipt with a valid MMSI and timestamp counts as "heard", even if its
   position is unusable. A bad position therefore never creates silence. Receipts in the same
   second collapse to one point; two *different* valid positions in the same second are a conflict,
   so the vessel is still heard but no position is chosen.
2. **Gap.** Two consecutive heard points more than 60 minutes apart. The two endpoints are the
   positions of those heard points. The route in between is unobserved and is never drawn.

### Peer coverage and a prior-only baseline

3. **Peers during the silence.** The silence is split into 15-minute bins. In each bin we count the
   distinct *other* vessels heard with a valid position within 10 km of the first endpoint, and the
   same for the second endpoint, using only reports strictly inside the silence. The bin's count is
   the smaller of the two, so both ends need evidence. A peer heard many times counts once, and the
   focal vessel never counts.
4. **Baseline.** The same bins shifted back by 1, 2, 3 and 4 whole weeks. A week counts only if it
   lies entirely in loaded, validated data, and all 4 weeks are required. Later data never
   enter, so a past classification cannot change when more data arrive.

### Classification and abstention

5. **Order of decisions.** Any abstention reason makes the gap `unknown`. Otherwise, if traffic
   during the silence is below half of the baseline (observed/baseline < 0.5), the gap is
   `coverage_drop`: nearby traffic went quiet too, which points to reception, not to the vessel. Otherwise, if
   at least 80% of bins have 5 or more distinct peers, the gap is `supported`. Otherwise it is
   `unknown` with reason `sparse_peers`.
6. **Censoring.** A vessel still silent when the loaded data end gets a `censored` record with no
   end time and coverage `unknown`. Nothing is inferred before a vessel's first receipt.

| Abstention reason | When the detector refuses to judge |
|---|---|
| `long_gap` | silence longer than 24 hours |
| `ingestion_hole` | a source day inside the silence is not a validated input |
| `endpoint_conflict` / `endpoint_no_position` | an endpoint has contradictory or no position |
| `endpoints_far_apart` | the endpoints are more than 10 km apart, so one neighbourhood cannot describe the silence |
| `insufficient_baseline` / `zero_baseline` | fewer than 4 usable baseline weeks, or no peers in them at all |
| `sparse_peers` | baseline exists, but fewer than 80% of bins reach 5 peers |

### Thresholds are hypotheses

| Threshold | Value | Status |
|---|---|---|
| minimum silence | 60 min | provisional |
| longest reviewable silence | 24 h | provisional |
| bin size | 15 min | provisional |
| neighbourhood radius | 10 km | provisional |
| maximum endpoint separation | 10 km | provisional |
| distinct peers for a "covered" bin | 5 | provisional |
| covered-bin fraction for `supported` | 0.80 | provisional |
| baseline | 28 days (4 weekly windows, all required) | provisional |
| observed/baseline ratio for `coverage_drop` | 0.50 | provisional |

None of these values has been calibrated against labelled data; the holdout review (GS-10) is
where they would be tested. Results below should be read as "under these settings".

### Implementation on the course stack

| Engine | What it does for Q1 | Evidence that it matches the reference |
|---|---|---|
| Python oracle | the reference above | synthetic tests for every state and reason; chunked processing equals the global sort |
| Spark DataFrames (`coverage_gaps_spark`) | gaps with `lead` over a per-vessel window; peer counts by exploding each silence into bins and week shifts and joining on (bin, latitude band) with an exact distance test; executors call the oracle's own decision function | events identical to the oracle's on every synthetic scenario, on random multi-vessel data, with 1, 4 or 7 partitions, and on all 2,640 events of the real pilot ([q1_spark_parity.json](../q1_spark_parity.json)) |
| Spark on YARN, raw files on HDFS | the whole run on the NYU Dataproc cluster | pilot: all 2,640 events identical to the oracle ([q1_spark_yarn_run.json](../q1_spark_yarn_run.json)); month: see 5.1 |
| Spark reader over the GS-05 lake (`q1_silver_input`) | builds the detector's input from the published `silver/heard_at` table, checking every row against the table's contract (15 fields, provenance, one snapshot) before selecting anything | on the one published day (2024-01-02), the same 281,634 receipts as the raw-file loader, with 0 differences ([q1_silver_real_check_2024-01-02.json](../q1_silver_real_check_2024-01-02.json)) |
| Hadoop MapReduce (two streaming jobs) | a coverage grid: distinct vessels per 0.1° cell and 15-minute bin | identical to Spark `countDistinct` and the oracle on the real 2024-02-05 day: 217,707 cell-bins, 0 differences (q1_coverage_gaps.md, "Coverage grid") |

### How we test that the detector is right

Besides the synthetic tests, we injected omissions into real traffic. We took vessels that were
reporting every few minutes, deleted about 90 minutes of their own reports, and checked what the
detector said under five controls: only the vessel silenced; the whole neighbourhood silenced; the
day marked unavailable; the baseline emptied; and vessels whose endpoints were more than 10 km
apart. For the first two controls, each case's expected class is predicted by a second, independent
implementation of the rule. The run passes only with the full requested sample (30 near and 10 far
cases) and a positive contrast: well-covered gaps must flip from
`supported` to `coverage_drop` when their neighbourhood is silenced. A detector that answers
`unknown` for everything fails. These are correctness tests on injected silences, not estimates of
how often real vessels switch off.

---

## 5.1 Results — Q1

### Pilot day: 2024-02-05, New York Bight

Record: [q1_pilot_summary.json](../q1_pilot_summary.json). One Monday evaluated against the four
previous Mondays, in one port-heavy region (40.20–40.90 N, 74.30–73.30 W). 36.3 million rows read,
1.21 million receipts kept.

Counted gaps: **94 — 89 `supported`, 0 `coverage_drop`, 5 `unknown`** (4 `sparse_peers`, 1
`endpoints_far_apart`). 80 of the 89 `supported` gaps start and end less than 100 m apart: vessels
at berth or anchor going quiet for hours while other ships near both ends were heard at normal
levels (in the stationary worked example, 147 to 186 peers in every 15-minute bin). Spark on YARN reproduced all 2,640 detector events of this run exactly.

### Injected-omission controls on the pilot traffic

Record: [q1_injected_controls.json](../q1_injected_controls.json). Verdict `passed`: 30 of 30
requested near cases and 10 of 10 far cases selected, 40 of 40 subset checks identical.

| Control | Result |
|---|---|
| only the vessel silenced | 30/30 recovered exactly; 28 `supported`, 2 `unknown` (`sparse_peers`); all 30 as predicted |
| neighbourhood silenced too | 30/30 `coverage_drop`, as predicted; all 28 well-covered cases flipped from `supported` |
| evaluation day unavailable | 30/30 `unknown` (`ingestion_hole`) |
| baseline emptied | 30/30 `unknown` (`zero_baseline`) |
| endpoints far apart | 10/10 `unknown` (`endpoints_far_apart`) |

### Main result: the February 2024 dev month on Spark/YARN

Record: [q1_month_run.json](../q1_month_run.json); exact input spec:
[q1_month_spec_2024-02.json](../q1_month_spec_2024-02.json). All 29 days of February evaluated in
the same region. The 28 days before the month (2024-01-04 to 01-31) were also loaded, so that every
February day has four prior weeks of baseline. One Spark application on YARN (4 executors) read 57
hash-bound days (425,692,758 rows) and kept 17,010,876 receipts: those of 953 focal vessels plus
every vessel heard nearby as a potential peer. All 17 report checks pass.

**Every event accounted for.** The run produced 15,808 events, each in exactly one bucket:

| Bucket | Events |
|---|---:|
| **counted**: final, on a February day, both endpoints in the core region | **4,593** |
| final on a February day, an endpoint outside the core | 3,491 |
| censored on a February day (vessel still silent when data end) | 563 |
| final on a January baseline day (not a month result) | 6,813 |
| censored on a January baseline day | 348 |

**The counted gaps.** Fractions are of the 4,593 counted gaps only. The interval is a
day-clustered bootstrap (10,000 resamples of the 29 days, seed 6513), computed from the committed
per-day table; it treats days as exchangeable and ignores dependence between neighbouring days, so
it is descriptive, not a population estimate.

| Class | Gaps | Share | 95% day-bootstrap interval | Distinct vessels | Median duration |
|---|---:|---:|---|---:|---:|
| `supported` | 3,474 | 75.6% | 72.6–78.5% | 285 | 466 min |
| `coverage_drop` | 47 | 1.0% | 0.6–1.5% | 11 | 306 min |
| `unknown` | 1,072 | 23.3% | 20.4–26.4% | 268 | 2,697 min |

Every day has counted gaps (85 to 206 per day), and the `unknown` share varies a lot by day (4.7% to
43.4%). Reasons for `unknown` (a gap can have several): `long_gap` 789, `sparse_peers` 253,
`endpoints_far_apart` 40, `zero_baseline` 1. `coverage_drop` gaps appear on 21 of the 29 days,
with the most (9) on February 20.

**The month reproduces the pilot.** February 5 is both the pilot day and a month day, read from the
same source bytes. All 94 gaps the pilot counted reappear in the month run with identical
endpoints, class, evidence and geometry. The month counts 78 more on that day (172 in all: 138
`supported`, 34 `unknown`), and every one of them ended after the pilot's data stopped (2024-02-06
00:00 UTC): 70 were still open (censored) when the pilot's day ended, and 8 started less than an
hour before its end. A one-day window simply cannot close gaps that run past midnight.

### Reading it

- **Most counted gaps are `supported`, and that is mostly a statement about the harbour.** The study
  region is a busy harbour approach, so many peers are heard almost all the time. On the pilot day,
  80 of the 89 `supported` gaps were stationary vessels. The month record does not yet split
  stationary from moving gaps; that split, and the anchorage and port layers, should be applied
  before any gap is discussed individually.
- **`unknown` is mostly long silences.** 789 of the 1,072 `unknown` gaps are longer than 24 hours,
  beyond what one neighbourhood comparison can judge.
- **`coverage_drop` is rare but present** (47 gaps), unlike the pilot day: over a month there are
  times when the whole neighbourhood goes quiet, and Q1 then attributes the silence to reception
  rather than to the vessel.

### Sub-threshold control for the review (U2)

The 60-minute threshold is a hypothesis (4.1), so the review also needs to see what it leaves out.
For that, the February inputs were run once more with only `dark_gap_min_minutes` lowered to 30
(PO release on #11). Nothing was downloaded: the 57 raw files already on HDFS were re-hashed
against the reviewed spec and read in place, and only the threshold and its config hash
(`103f1a7a9ad134a5`) changed. One YARN application (`_16871`, FINISHED / SUCCEEDED, 1,712 s wall)
produced 25,651 events, all 16 report checks passing
([q1_month_run_2024-02_dark_gap_30.json](../q1_month_run_2024-02_dark_gap_30.json)). The record is
labelled a threshold re-run: it is not a second result for February, and the year checker refuses
it.

From that run, GS-10 gets a control frame of silences the detector does not report: 724 review
units holding 949 silences of 30 to under 60 minutes, none touching a silence of an hour or more,
in four strata declared before any counting
([summary](../gs06_u2_subthreshold_frame_2024-02.json)):

| Stratum | Units |
|---|---:|
| stationary, 30–45 min | 465 |
| stationary, 45–60 min | 181 |
| moving, 30–45 min | 46 |
| moving, 45–60 min | 32 |

Reviewers' labels on a sample of these units will show whether real dark events sit just below
the threshold. Until then the frame is a sampling frame, not a result, and it is never pooled with
the 60-minute counts.

### Lake reader on a real published day

Q1 has not yet run on the GS-05 lake, because only one day of it is published. That day was used
to check the reader. On YARN (application `_16489`, FINISHED / SUCCEEDED), the reader read a
read-only copy of the published 2024-01-02 `heard_at` table, and the existing raw-file loader read
the same day's NOAA file (SHA-256 `43bf674d…`), each selecting New York Bight receipts as for one
evaluation day:

| Check | Result |
|---|---|
| `heard_at` rows passing the reader's contract checks | 7,292,731 of 7,292,731 |
| Receipts kept: lake / raw file | 281,634 / 281,634 |
| Receipts found by only one of the two | 0 / 0 |
| Focal vessels: lake / raw file | 416 / 416 |
| Source hash and snapshot equal to the declared values | yes |

So on real published rows the reader gives the detector exactly the input the raw-file path gives.
The record is [q1_silver_real_check_2024-01-02.json](../q1_silver_real_check_2024-01-02.json). This
checks the input for one day; it runs no detection (one day with no baseline could only give
`unknown`).

### Limits of these results

- One region, one month, under provisional thresholds; no holdout review yet (GS-10), so there is
  no precision or recall, and the injected controls test correctness, not real-world rates.
- Raw-file input for the month, not the GS-05 lake. The lake reader matched the raw-file path
  exactly on the one published day, but no month of the lake exists to run Q1 on. No single-node
  oracle over the whole month: correctness rests on the pilot-day parity, the multi-day synthetic
  parity tests, and the reproduced pilot day.
- The YARN application ID, timings and per-day row counts are runner-reported; the source hashes
  can be checked independently by re-downloading the days in the committed spec.
- The month run is not capacity evidence (GS-13) and was not run under an approved budget; see
  section 6.

---

## 6 (T1 part) — Full-year run (GS-14)

**Not complete.** GS-14 (all 366 days of 2024, with checksum and detector-completion manifests,
where a missing day blocks any full-year claim) still depends on GS-10, the evaluation protocol.
The year checker accepts one month record, February's, so it counts **29 of 366** evaluation days
and reports the year `incomplete` ([gs14_completeness_2024.json](../gs14_completeness_2024.json)).
GS-13 has since completed the capacity assessment for a five-owner shard plan, but that is not
permission to run: each run needs a written PO release and a fresh free-space check at launch
([capacity worksheet](../capacity_worksheet.md), releases on #15).

What exists beyond February:

- **Pilot days fixed in advance.** February keeps its reviewed pilot (2024-02-05); every other
  month's one-day pilot was chosen by a seeded hash before that month ran, and the PO signed off
  the list ([gs14_pilot_days_2024.json](../gs14_pilot_days_2024.json)). The month report and the year
  checker reject any other day, so no month can be checked against a pilot picked after its
  results were seen.
- **Pilots under the written release.** Owners ran their own one-day pilots, each a single-core
  run on five verified source files, and reported them on #15. The 2024-05-09 pilot used
  1,294,779,667 B of source files, took 25 minutes and produced 3,130 events, 184 of them counted
  gaps on the day (163 `supported`, 21 `unknown`). The 2024-06-28 pilot is blocked: its five
  source days need 1,429,349,626 B, above the release's 1.3 GiB local cap, which was not raised.
  These are owner-reported cross-checks. A pilot adds no days to the year count; only an accepted
  month record does.
- **One record per month, written once.** The month report and the pilot summary now write one
  file per month and refuse to replace February's reviewed files (#117, #119), so a later month
  cannot overwrite the evidence the checker relies on.

The only timed run is still February, one month in one region: one YARN application with 4 single-core
executors, 2,123 s wall time by YARN's own report. The job's own timers give 1,272 s for reading,
hashing, parsing and selecting from the 57 compressed files in Python and 847 s for detection and
output; the remaining ~5 s of YARN's wall time falls outside both timed phases (startup and shutdown)
([q1_month_run.json](../q1_month_run.json)). The month's HDFS directory used 11.0 GB at replication 1,
read by the author on the cluster master and recorded in
[q1_coverage_gaps.md](../q1_coverage_gaps.md) (author-reported, not part of the run record). These
numbers describe that one run on a shared cluster.
They are not a scaling measurement (one configuration, non-splittable inputs, parsing-bound), and
we do not extrapolate them to a year: the study region is one small box while a full-year run would
cover the whole US release, and GS-13's fit estimates storage for the shard plan, not this job's
runtime at year scale.

---

### Not yet done (owed for a complete Q1)

- Q1 on a GS-05 lake window instead of raw files. The reader is merged and matched the raw-file
  path on the one published day; a published window of 29 evaluation plus 28 baseline days does not
  exist yet.
- Stationary vs moving split and anchorage/port context on the month's counted gaps.
- A second region away from a major port, to see whether `supported` behaves differently offshore.
- Holdout review of a sample of `supported` and `unknown` gaps (GS-10), to test the thresholds.
- Labels on the sub-threshold control frame (GS-10), to see what the 60-minute threshold misses.
- Month records beyond February, each with its preselected pilot and a written release; the
  June pilot is blocked by the local disk cap.
