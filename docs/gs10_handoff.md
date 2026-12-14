# GS-10 preparation and remaining handoffs

Owner: Seshank (`seshxnk14`), T5. Issue: #11. This is local implementation
preparation, not a claim that the evaluation protocol has been frozen or that
GS-10 is complete. No holdout labels or measured accuracy are supplied here.

## Reproducible protocol metadata

`ghost_ships.validation.manifest.prepare(request, config)` builds one detector's
private review manifest from supplied metadata. Its JSON request has exactly:

- `protocol`: `id`, `detector_version`, `source_snapshot` (SHA-256), `rubric`,
  `reason_codes` (distinct strings), two distinct `reviewers`, `confidence`,
  boolean `unseen_vessels`, and `slices`.
- `slices` inside the protocol: `calibration` and `holdout`, each with UTC-offset
  `start`/`end` timestamps (end exclusive) and a versioned `region` reference.
  Identical region references cannot have overlapping time windows. Different
  region references are **not** proof that their geometries are disjoint.
- `units`: records containing only `id`, `group`, `vessels` (private references),
  `slice`, and `stratum`. Group fragments into one review unit first. Duplicate
  units/groups and cross-slice vessel reuse under `unseen_vessels=true` fail.
- `allocations`: positive counts keyed by `flagged:<stratum>` or
  `unflagged:<stratum>`. Each frame's sum must equal the corresponding configured
  per-detector sample size. Every holdout unit needs an allocated stratum.

The complete synthetic request in `tests/test_review_manifest.py` illustrates
the format. Its windows, IDs, reviewers and thresholds are fixtures, not a
recommended research protocol. Do not substitute them for an approved design.

```bash
PYTHONPATH=src python3 -m ghost_ships.validation.manifest REQUEST.json \
  --config configs/config.yaml --out NEW_PRIVATE_PATH.json
```

The CLI reads the repository YAML configuration, not credentials. It writes a
new owner-readable JSON file and prints only status, missing criteria and the
manifest fingerprint. Use private ignored storage: frames can identify vessels.
It never overwrites an existing manifest, even a blocked one.

`promotion_min_adjudicable` (`40`) and `promotion_max_interval_width` (`0.30`) are
now set in the shared config by PO decision on #11, so `manifest.prepare` returns
`ready_for_owner_review` for valid inputs; if either policy input is unset
(`null`), status is `blocked`, exit code is 1 and `draw` is null. Reaching `ready_for_owner_review` still does not authorize opening holdout
evidence without explicit fingerprint approval in
`docs/gs10_approved_manifests.json` via a reviewed PR (PO delegation on #11).

Per the PO's dependency-loop decision on #11 (items 1–4 and 7):
1. **Fixed Mar–Dec days (decision 1):** Only the 10 Mar–Dec days in
   `docs/gs14_pilot_days_2024.json` (`gs14-pilot-v1`, seed `6513`; the file
   also lists Jan 9 and Feb 5 for calibration) are authorized as holdout frame
   inputs, not full month runs.
2. **Detector-only outputs (decision 2):** Generating silver/positions and detector outputs
   on those days is permitted before protocol freeze, with no labels, review
   votes, GFW comparison, ranking, or threshold/rubric changes informed by them.
3. **GS-10 owns the draw (decision 3):** Frames still pass through `manifest.prepare`, and
   no review page opens holdout evidence until the manifest fingerprint is
   approved in `docs/gs10_approved_manifests.json`.
4. **GS-13 stop gates bind (decision 4):** Published-generation cleanup, per-owner quota
   probes, cluster re-measurement, gold sizing, and written run-release still
   gate any multi-day Mar–Dec run.
5. **Sub-threshold controls, 30–60 min silences (decision 7):** Approved as a separate T1
   slice from the same receipts at a 30-min extraction threshold, with
   `dark_gap_min_minutes: 60` unchanged, tests first, no relabelling of flagged
   units, and predeclared U2 strata.
Shortfalls stay in their original strata and do not trigger replacements.

The record binds the parsed config, complete supplied frame, protocol and draw
to SHA-256 fingerprints. `manifest.read(path)` rebuilds and compares the record;
changed metadata or a different draw fails. Keep the fingerprint separately in
the reviewed protocol record. This is consistency checking, not a signature:
someone able to rewrite both inputs and hashes can produce another proposal.

The helper cannot authenticate source files, establish that a supplied unit
actually belongs to its claimed time/region, verify reviewer independence, or
prove that holdout evidence has never been inspected. Owners must establish
those facts before approving a freeze. No GFW/rank/label fields are accepted
in the sampling metadata; actual blinded review still needs the GS-17 U2 UI.

## What upstream progress enables

Checked against upstream main `fb2d84b` on 2026-12-13:

- GS-05 is completed upstream; use the selected-generation contracts and source
  identities, not an arbitrary Parquet directory as evidence of publication.
- GS-06 is completed (#69). Its merged aggregate injected-control report can be read using
  `validation.controls`. Preserve per-scenario counts: reused injected windows
  are not independent real-world labels. The merged silver reader validates a
  one-day handoff, but the documented 57-day baseline/evaluation silver window
  does not yet exist.
- GS-07 is completed (#70); whole-day parity and acceptance wording merged in
  #66/#68. Its proximity output is development evidence, not proof of transfers.
- GS-08 remains open. Reference/full-day/split-censoring paths have merged;
  the Spark follow-up is #72. Do not claim the entire task is completed.

## Actual output inventory and missing private files

The repository has `docs/q1_pilot_summary.json`, `docs/q1_month_run.json`,
`docs/q1_injected_controls.json`, and the GS-07 YARN receipt/status pairs.
These are aggregate evidence, not the private event/segment populations. At the
local check on 2026-12-13, there was no `data/raw/` or `data/gold/` directory and
no real event-level JSONL/Parquet file. The committed dashboard example is synthetic.

`validation.development.inventory` consumes actual detector-shaped JSONL in a
bounded development handoff. Tests run GS-06, GS-07, and GS-08 code on synthetic inputs
and feed their outputs into this adapter. It retains unknowns, coverage drops,
censored/open records and complete evidence, with no labels or automatic sample.
Fragment grouping remains explicitly unset for review by the detector owner.

```bash
PYTHONPATH=src python3 -m ghost_ships.validation.development PRIVATE_EVENTS.jsonl \
  --detector gs06 --digest-mode gs06-canonical \
  --source-snapshot REVIEWED_SNAPSHOT --config-hash REVIEWED_CONFIG_HASH \
  --expected-sha256 REVIEWED_EVENTS_DIGEST --max-records APPROVED_CAP \
  --max-bytes APPROVED_BYTE_CAP --out NEW_PRIVATE_INVENTORY.json
# Or for GS-08 (requires evidence_kind in duplicates/conflicts/speed_edges/isolated_jumps/multi_track/split_patterns,
# 9-digit mmsi, event_id, and known status; statusless duplicates/conflicts are bucketed by evidence_kind):
PYTHONPATH=src python3 -m ghost_ships.validation.development PRIVATE_GS08_EVENTS.jsonl \
  --detector gs08 --digest-mode bytes \
  --source-snapshot REVIEWED_SNAPSHOT --config-hash REVIEWED_CONFIG_HASH \
  --expected-sha256 REVIEWED_EVENTS_DIGEST --max-records APPROVED_CAP \
  --max-bytes APPROVED_BYTE_CAP --out NEW_PRIVATE_INVENTORY.json
```

The Q1 monthly/YARN receipt hashes events in canonical event order, not necessarily
the source file's exact byte order. The adapter explicitly supports that convention
and records both the receipt digest and raw file digest. GS-07 uses `--detector
gs07 --digest-mode bytes`, matching the producer's complete JSONL byte hash.
The expected digest/source/config must come from the independently reviewed
receipt. Computing a digest from an arbitrary file does not establish provenance.
Output files are created once with owner-only permissions.

GS-06's canonical final IDs are retained; censored alert IDs are kept distinct.
GS-07 segments lack canonical event IDs, so only scoped private `gs07-artifact:`
content references are generated. They are not published IDs or fragment groups.
GS-08 `gs08:<id>` references use the GS-08-local `event_id`, not the versioned
GS-05 schema.
Below-minimum-span and unknown outputs are not automatically eligible unflagged
controls. Detector outputs alone cannot supply the unflagged sampling population.

Needed from Aleena: the approved development `events.jsonl`, matching pilot or
month receipt, source/config identities and eligible unflagged-window definition.
Needed from Vidyarth: private segment JSONL matching the committed GS-07 receipt,
its source snapshot/config and fragment/window policy. Benchmarking additionally
needs the corresponding bounded input receipts/positions, not only detector outputs.

## Before issue completion

1. Receive reviewed, versioned detector populations and eligible unflagged
   frames from T1/T2/T3, with fragment grouping and unknown/censored accounting.
2. Agree calibration/untouched-holdout windows, region versions, rubric, reason
   codes, reviewers and confidence. Any minimum-count/interval-width decision
   changes shared `configs/config.yaml` and `docs/thresholds.md` together and
   requires owner review; this branch chooses no silent defaults.
3. Prepare the manifests, review the identities and record the approved hashes
   before opening holdout evidence. Keep flagged support and unflagged miss
   audits separate. No tuning, redraws or replacements based on outcomes.
4. Coordinate U2 review/export with T2. Preserve two original votes and explicit
   adjudication; report unknowns, denominators, intervals and sufficiency status.
5. Obtain T3's complete, pinned full-window GFW and dated-identity handoff, or
   record the external-comparison blocker. The tiny access probe is not that
   handoff. Credit Global Fishing Watch; agreement is not ground truth.

Keep this work in the GS-10 branch/PR. The existing local branch has been
fast-forwarded to upstream `fb2d84b`, preserving the newer upstream README/status
text and the uncommitted GS-10 changes. No new commit was created. Check for
further upstream changes before publication. Before review: full `make test`, meaningful
README update, and accurate task/board/PLAN/issue status in the same PR when a
status change is actually proposed. No completion or assignment changes here.

## Coordinator refresh 2026-12-13

- Live `main` remains `fb2d84b636a16932438699bc7e3a27ae92c373c2`.
- Issue #11 remains open, assigned to `seshxnk14`, and is labeled planned with
  `blocked-by-dependency`.
- No open GS-10 PR or Seshank review request exists.
- PR #72 is GS-08 Spark at head `b3a999b910f5b7a2ce5725f944c190b93d63e3cf`;
  PR #73 is GS-08 silver reader at head
  `e0555690ffbfd96ae912a00470f853896033bc4f`. Both request Shaahid.
- GS-10 targeted suite: 25 tests passed, zero skips.
- Full GS-10 `make test`: 873 tests passed, 68 optional skips.
- No approved Aleena/Vidyarth development event or segment population was found.
- Existing uncommitted GS-10 files remain untouched. No commit, push, PR,
  issue update, review submission or cluster run was performed.
