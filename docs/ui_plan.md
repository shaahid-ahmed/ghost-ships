# UI/UX ladder — one visible, honest interface per iteration

Rule: **every iteration ships a UI a human can open**, and each one is strictly better than the
last. The interface is not a final-week deliverable; it is how the team reads its own evidence.
Owner: T2 (map/UI lane), with the question owners supplying the views they will demo.

## Honesty requirements that outrank visual polish

1. The provenance banner is mandatory and must state exactly what backs the view:
   `SYNTHETIC FIXTURE`, `PILOT SAMPLE (<days>, <region>)` (e.g. `PILOT SAMPLE (3 days)`; the
   first U1 cut is `PILOT SAMPLE (1 evaluation day 2024-02-05, region ny_bight)`), `DEV MONTH`,
   or `FULL 2024 (manifest <id>)`.
2. Abstention is first-class: `supported`, `coverage_drop`, `unknown` and censored records are
   always visible and filterable. Never hide an `unknown` to make a screen look decisive.
3. Every event shows its **limits** text and its source refs next to the numbers.
4. Never render an interpolated path through a gap; show known endpoints only.
5. No intent, crime or guilt language anywhere in the copy. "Candidate", "apparent", "unknown".
6. An unscored event shows "unknown (not scored)", never 0.
7. Global Fishing Watch attribution appears on any view that uses GFW data.
8. Performance budget: a view never loads more than it can draw — bounded queries, paging and
   a stated cap, even when the lake holds a full year.
9. Accessible by default: keyboard-reachable rows, visible focus, labelled controls, works in
   light and dark, readable without colour alone (status words, not just colour).

## The ladder

| Iteration | Milestone | What ships | Backed by | Acceptance |
|---|---|---|---|---|
| **U0** | M0 (done) | `dashboard/u0_review.html` — event table, filters, evidence panel, limits, abstention pills, synthetic banner | hand-written fixture | Opens via `make ui`; banner names the fixture; tests assert the banner, the schema keys and the absence of intent words |
| **U1** | M1 (done, GS-12) | Pilot map + table: event markers, basemap, time brush, row↔map linking. Delivered U1 is `dashboard/u1_pilot_map.html` built from the GS-06 **one-day NY Bight pilot** (2024-02-05) via `scripts/build_ui_snapshot.py`; PO decision on #13 closed GS-12 on this cut. Multi-day / dev-month views (and the display cap they need) are GS-17 scope. Gap detector only: GS-07 close-pair events are not in U1; they are on the separate GS-17 close-pair map below | real pilot `gold/` records | Loads from a built snapshot; banner states pilot scope; marker count equals the manifest count |
| **U2** | M2 | Review workspace: per-detector views, evidence charts (peer-coverage per bin, pair separation over time), two-reviewer labelling with reason codes, side-by-side flagged vs unflagged | dev-month detector output | A reviewer can label 50 events without leaving the UI; labels export with sampling weights for GS-10 |
| **U3** | M3 | Replay console: live alert feed with provisional → final transitions, the three delay metrics, state/eviction counters, run-manifest page with per-day status | replay + full-year manifests | Alerts appear with correct clock semantics; a censored/evicted alert is visibly marked, not dropped |
| **U4** | M4 | Demo build: five per-question views matching the presentation slots, bounded full-year extracts, uncertainty read-outs, GFW agreement panel (or its blocker), one-click example tour | full-year gold + evaluation | Demo script runs end to end inside the UI; every number on screen traceable to an artifact |

## Interaction model (stable across iterations so work compounds)

- **List → detail**: a filterable candidate list on the left, evidence on the right. U0 fixes
  this shape; later iterations add the map above the list and charts inside the detail panel.
- **Filters** are always the same four axes: detector, coverage status, event status, time.
- **Every row** carries: detector, participants, window (with "open / right-censored" when
  `window_end` is null), coverage pill, status.
- **Every detail panel** carries: ids, position or the reason there is none, triage score or
  "unknown (not scored)", limits block, evidence key/values, source refs.

## Stack

Plain HTML/CSS/JS with no build step for U0–U1 (reviewable in a PR, zero install, loads from a
static server). Add a map library at U1 and charts at U2 only if they stay dependency-light and
work offline; record any dependency in `requirements.txt` or `package.json` with its reason.
A React rewrite is explicitly out of scope unless the rubric rewards it.

## Run it

```bash
make ui     # serves dashboard/ at http://localhost:8000/u0_review.html
python3 scripts/build_ui_snapshot.py   # after a GS-06 pilot run; then /u1_pilot_map.html
python3 scripts/build_close_pair_snapshot.py --display <private display.jsonl>   # then /u2_close_pairs.html
python3 scripts/u2_review.py draw|bundle|merge ...   # then /u2_review.html (U2 labelling, below)
python3 scripts/build_u3_snapshot.py --synthetic   # then /u3_replay.html (partial U3 slice, below)
```

**Partial U3 slice: replay console (GS-17; PO decisions on #18, 2026-12-14).**
`dashboard/u3_replay.html` shows one bounded GS-09 file replay: replay transitions
(`provisional`/`unknown`/`retracted`) and GS-06 seam outcomes (`final`/`censored`/`held`) as
separate records, linked only by equal alert IDs; the three metrics as **per-run phase
runtimes** (not event-to-alert delays or sink acknowledgement); "eviction not modeled in this
bounded file replay"; and a per-day panel that reads `docs/gs14_completeness_2024.json` (headline
"INCOMPLETE: 29 of 366 days evaluated", with its rule; faults on anything it does not recognise)
and supplied GS-05 publication receipts as separate sources ("no publication in supplied
receipts" otherwise). The export must open with an envelope equal to its receipt's source,
config and rows, over a one-UTC-day half-open window whose date is its `day`, plus the replay clock
(`at` is replay UTC, checked against `base_clock`..flush, never against source times). The per-alert export is T4's (`--transitions-out`, proposed format `gs09-transitions-v1`
in `ghost_ships.ui.replay_u3`); until a reviewed paired export exists the page runs on a labelled
`SYNTHETIC_FIXTURE`. **Not U3 acceptance:** eviction is not modelled, and no real paired export
has been reviewed.

**U2 labelling workspace (GS-17; format and PO decisions on #11, 2026-12-14).**
`dashboard/u2_review.html` lets two reviewers independently label the units of one review set
and export a write-once vote file each (`gs17-u2-votes-v1`); `scripts/u2_review.py merge` checks
both files and calls GS-10's own `resolve`, `agreement_rate` and `weighted`. The review set is a
plug-in input: a **calibration** draw from the development frame (own seed, labelled
`CALIBRATION`, never holdout) or a **GS-10 manifest**, accepted only if `manifest.read`
reproduces it, it has a draw, and the PO has listed its fingerprint in
`docs/gs10_approved_manifests.json` (empty today). Labelling is blinded: no stratum, flagged or
detector status, evidence label or cluster degree reaches the page. This is the U2 mechanism; U2
acceptance still needs two reviewers to complete GS-10's frozen labelling in it.

**GS-17 slice toward U2 (in progress; PO decision on #18, 2026-12-14).**
`dashboard/u2_close_pairs.html` has two separate layers, picked with the Detector filter and never
drawn together: the GS-07 close-pair segments of one day (2024-01-02, NY Bight) and, per the PO
decision on #18, the reviewed GS-06 gap candidates of the U1 pilot day (2024-02-05). Each layer has
its own banner naming its day and provenance. The close-pair layer is on a map, linked to a table
and an evidence panel with **pair separation over time** (one dot per observed contact, no line). Each marker is the pair's two observed fixes at their closest approach;
no route or connecting line is drawn. Every segment is loaded and counted (`candidate`,
`below_min_span`, `unknown`, `open`). The default view is `candidate`, and at most `ui_max_events`
markers are drawn per page. The banner says proximity only: candidates for review, not findings
or confirmed encounters, port context unknown. The detector filter keeps `close_pair` and `gap`
separate. The gap layer is built by the unchanged U1 builder from the pilot run (same evidence
contract and `PILOT_ANCHOR` digest check, so it is `PILOT_SAMPLE` only for the reviewed pilot). It
shows every loaded disposition, including `unknown` gaps with their reason and censored gaps
listed without a position; its banner reads "Q1 gaps: 2024-02-05 (pilot day; close pairs:
2024-01-02) — …". 2024-01-02 is not used for gaps: its four-week baseline is in December 2023,
outside the data, so every gap that day would be `unknown`.
The snapshot is built from a private display extract (`scripts/gs07_display_extract.py`, run on
YARN; it refuses unless the re-derived segments match the reviewed GS-07 `events.jsonl` digest)
checked against its display receipt and the reviewed GS-07 receipt. It is labelled `PILOT_SAMPLE`
only when both receipts are the committed, digest-pinned files (`close_pair_snapshot.ANCHOR`).
This is **not** U2 acceptance: two-reviewer labelling, label export with sampling weights (GS-10)
and dev-month output are still to come.

`dashboard/app.py` stays a fail-fast stub; GS-12 delivered U0/U1 as static pages (U1 reads a
built real-pilot snapshot). Any served application is GS-17 scope.
