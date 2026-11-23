# Q1 coverage-qualified gaps (GS-06): reference semantics

Owner: T1. Code: `src/ghost_ships/detectors/coverage_gaps.py` (single-node reference, also the
oracle the Spark job must match). Tests: `tests/test_coverage_gaps.py`. Thresholds are read from
`configs/config.yaml` (see [thresholds](thresholds.md)); a missing key fails closed. Synthetic
fixtures only so far: **no AIS gap results exist yet.**

## Pipeline, exactly

1. **heard_at timeline.** Every receipt with a usable MMSI and time is a heard point, even if
   its position is unusable. Same-second receipts collapse to one point (order-independent).
   Position QC never removes a heard point, so it cannot manufacture silence.
2. **Gap.** Consecutive heard points more than `dark_gap_min_minutes` apart (strictly greater).
   Endpoint positions are the positions of those two heard points; the route between them is
   unobserved and never drawn (geometry is a two-point MultiPoint, or null with a reason).
3. **Abstention checks** (any one makes the gap `unknown`, reasons recorded):
   `long_gap` (> `dark_gap_max_review_hours`), `ingestion_hole` (a source day in the gap is not a
   validated input), `endpoint_no_position`, `endpoints_far_apart`
   (> `coverage_max_endpoint_separation_km`), `insufficient_baseline`, `zero_baseline`.
4. **Peer coverage.** Bins of `coverage_bin_minutes` that intersect the open silence. Per bin:
   number of distinct OTHER MMSIs with a valid position within `coverage_radius_km` of either
   endpoint. Repeated messages from one peer count once; the focal vessel never counts.
5. **Baseline, prior-only.** The same bins shifted back by whole weeks, k = 1 ..
   `coverage_baseline_days` // 7 (4 for 28 days). A week counts only if it lies wholly inside the
   loaded window and all its days are validated inputs. Baseline = mean of weekly mean peer
   counts; at least `coverage_min_baseline_windows` weeks are required. Later data never enter.
6. **Classification**, in this order: any abstention reason gives `unknown`; observed/baseline
   ratio below `coverage_min_baseline_ratio` gives `coverage_drop`; supported-bin fraction
   (bins with at least `coverage_min_distinct_peers`) at or above
   `coverage_min_supported_fraction` gives `supported`; otherwise `unknown` (`sparse_peers`).
7. **Censoring.** A vessel still silent when the loaded window ends gets a `censored` record
   (`window_end` null, coverage `unknown`). Nothing is inferred before a vessel's first receipt.
8. **Identity.** `event_id` hashes detector, version, config hash, source snapshot, MMSI and the
   gap's first heard time; run ID and input order are excluded. Censored records carry `alert_id`.
9. **Chunk parity.** `detect_chunked` processes time-partitioned chunks (e.g. UTC days) carrying
   each MMSI's last heard point, and must equal the global-sort `detect` (tested).

`supported` means only that other vessels near both endpoints were heard at normal levels during
the silence. It is reception evidence for those peers, never proof about the focal vessel's radio
or intent. `coverage_drop` is an observed drop, not a confirmed receiver outage.

## Decisions for team review

- **Data window.** The baseline needs the four weeks before any evaluated gap. The 3-day January
  pilot can only yield `insufficient_baseline`; gaps before 2024-01-29 can never have a full
  2024 baseline. The Q1 dev window should be February (or later) with the preceding four weeks loaded.
- Endpoint position comes from the bounding heard points only; a nearby valid fix is not borrowed.
- Neighbourhood is the union of both endpoint radii.
- No left-censored events are emitted (a vessel's first appearance is not treated as a gap end);
  PLAN mentions left/right censoring, so this is recorded here for review.
- `coverage_drop` takes precedence over `supported` when traffic is far below baseline.

## Not done

Spark implementation on the GS-05 lake, global-vs-partitioned parity on real pilot data, the
injected-omission control run on real traffic, and the Hadoop MapReduce coverage-grid demo.
