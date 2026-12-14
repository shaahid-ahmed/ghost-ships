# GS-09 → GS-06 finalization/coverage integration surface (FROZEN CONTRACT)

**Owner of this contract:** GS-09 / Lane S (Shaahid). **Owner of the
implementation it names:** GS-06 / T1 (AleenaBoscoK). This file is a *consumed*
interface specification only. GS-09 does **not** implement, call, or ship any of
the GS-06 behaviour described here, and the replay driver in
`ghost_ships.replay.driver` **must not** emit a `final`, `censored`, or
canonical-coverage event. Until GS-06 lands and is wired in behind a reviewed
seam, every replay transition is provisional/unknown and carries the explicit
`pending_gs06` label with `canonical_event_id = None` and
`coverage_status = "pending_gs06"`.

## What the replay produces today (Lane S, implemented)

Per MMSI, in strict source-event-time order, bound to one verified source
snapshot:

- `provisional` — an open candidate gap (trailing silence past the strict idle
  threshold), no return observed inside the replayed window.
- `unknown` — a closed candidate gap whose event-time watermark has passed; the
  replay cannot decide coverage, so it is explicitly undecided, **not** a final.
- `retracted` — a previously open provisional whose return arrived short of the
  gap threshold.

### Exact emission/release rule (spec, so parity is a check against a spec)

A file replay applies each receipt as its own tick (no idle tick between
receipts) and a single trailing global flush tick. Therefore:

- A **closed `unknown`** is released **per MMSI**, once *that vessel's own*
  event-time watermark has advanced **at least** `allowed_lateness_seconds`
  (inclusive, `>=`) past the gap's end — i.e. the vessel's maximum observed
  event time satisfies `max_event_time - gap_end >= allowed_lateness_seconds`.
  With positive allowed lateness, a gap ending at that vessel's last observed
  event cannot yet release; at **zero** allowed lateness it releases on the
  return itself (the inclusive boundary).
- A trailing **`provisional`** is emitted at the flush tick only when the
  **global** event timeline (the maximum event time across *all* replayed
  MMSIs) extends **strictly more than** (`>`) the idle threshold
  (`min_gap_seconds`) past this MMSI's last event.
- A file replay emits **no `retracted`** (that requires an idle tick before a
  short return, which a file replay has none).

`batch_alerts` in `ghost_ships.replay.driver` recomputes exactly this spec,
independently of the state machine, and `replay_day` must stay equal to it.

Each transition carries: `participants` (single MMSI), `window_start`,
`window_end` (both source event UTC; `window_end` is `None` while open),
`source_snapshot`, and `pending_gs06 = True`. `event_id`/`canonical_event_id`
are always `None` here. The trailing `provisional` (and, outside a file replay,
a `retracted`) carries a `kind="alert"` `episode_id` (`alert_id`) under the
verified scope.

**PO decision (T4 replay alert ID, GS-06 seam still pending):** a closed
`unknown` always carries a stable `kind="alert"` `episode_id` from the gap's
start `Observation` under the verified `IdentityScope`. In a file replay there
is no idle-tick provisional, so the ID is minted when the gap is released;
if a provisional was already emitted in another replay mode, the `unknown`
reuses its ID. `finalize_window(alert_ids=…)` can map that alert to a canonical
event; `(source_snapshot, MMSI, window_start, window_end)` is an independent
verification key, **not** an alternate mapping scheme. A changed snapshot
or scope changes the ID; future-only receipts cannot change it. The replay
still does **not** produce canonical IDs, coverage classifications, `final` or
`censored` events: the GS-06/T1-owned adapter must verify the closed source
window and assign coverage before invoking `finalize_window`.

## The GS-06 surface the replay WILL consume (GS-06 implements; do not build here)

### 1. Canonical gap/final identity — `ghost_ships.lake.event_identity`

Already-frozen, scope-bound, deterministic ID scheme. The replay **reuses** it;
it must never invent a parallel scheme.

- `IdentityScope(source_snapshot, config_hash, detector, detector_version)` —
  immutable identity namespace. A change in source bytes, config, or detector
  version yields a different scope and therefore different IDs.
- `episode_id(scope, participants, observations, *, kind)` — the replay already
  uses `kind="alert"` for provisional/unknown alert IDs. GS-06 uses
  `kind="event"` for canonical finals.
- `finalize_window(scope, participants, observations, window_start, window_end,
  *, alert_ids=(), published=()) -> FinalResolution` — **GS-06-owned.** Resolves
  a *closed, bounded, coverage-qualified* episode into a canonical
  `event_id`, maps the replay's `alert_id`s onto it
  (`FinalResolution.alert_to_event`), and emits explicit `event_aliases` instead
  of mutating any previously published ID.

**Invariants the replay must satisfy when consuming this surface:**

1. The replay supplies `alert_ids` and the *verified* source window/observations
   only; it never computes the canonical `event_id` itself.
2. `finalize_window` is called **only** with a window proven closed by verified
   source coverage (never by replay-clock elapsed time — see `censor` in
   `replay.state`, which already fails closed on this).
3. A replay `alert_id` is stable across a byte-identical replay of the same
   snapshot, so GS-06's `alert_to_event` mapping is reproducible.
4. Late earlier/contradictory evidence produces an **alias**, never an in-place
   rewrite of a published `event_id` (enforced by `finalize_window`'s
   `event_aliases`).
5. A different `source_snapshot` ⇒ a different scope ⇒ a different `alert_id`;
   the replay must never silently reuse an ID across snapshots.

### 2. Coverage peer/baseline classification — `ghost_ships.detectors.coverage_gaps`

- `COVERAGE_STATES = ("supported", "coverage_drop", "unknown")` — **GS-06-owned**
  classification of a closed gap against near-endpoint peer reception and a
  prior-only weekly baseline.
- `decide_coverage(prev, nxt, p, peer_counts, window_start, window_end, days)
  -> (status, evidence)` — **GS-06-owned.** The replay never computes peer
  counts, baselines, or coverage states.

**Invariants the replay must satisfy when consuming this surface:**

1. The replay passes through GS-06's `coverage_status` verbatim; it does not
   derive, default, or soften it.
2. A gap is eligible for a GS-06 `coverage_status` only after `finalize_window`
   has accepted it as a closed, verified episode. Until then the replay reports
   `coverage_status = "pending_gs06"`.
3. The replay never upgrades its own `unknown` to `supported`/`coverage_drop`;
   only GS-06's `decide_coverage` may assign a `COVERAGE_STATES` value.

## Hard honesty boundary

AIS silence is not proof a transmitter was off, and a `supported` coverage state
is not evidence of intent. The replay emits candidates for review under the
`pending_gs06` label and defers every coverage/finalization judgement to GS-06.
No `final`/`censored`/canonical event is publishable from
`ghost_ships.replay`.
