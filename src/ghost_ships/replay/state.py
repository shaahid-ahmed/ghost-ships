"""Pure, bounded GS-09 clock/state experiment; not a deployed file replay.

One MMSI, one strictly event-time-ordered receipt stream. ``at`` and ``acquired_at`` are replay UTC;
Observation.at is source event UTC. No source timestamp is subtracted from a
replay wall-clock timestamp. ``at`` stands in for immediate in-memory emission,
not a measured sink acknowledgement. Callers retain ReplayState between steps;
there is no sink, durable checkpoint, detector coverage, multi-vessel watermark,
input manifest, or bounded pending-state horizon here. No ``final`` or
``censored`` transition is possible from this fixture-only API: replay time is
not a source window and this state has no GS-06 peer/baseline coverage or
compatible canonical GS-06 ID. Closed candidates become ``unknown``; a caller
must not publish them as GS-06 finals. Out-of-order and same-time conflicting
receipts fail visibly rather than being silently dropped.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone

from ghost_ships.lake.event_identity import IdentityScope, Observation, episode_id


def _utc(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("clock must be timezone-aware")
    return value.astimezone(timezone.utc)


@dataclass(frozen=True)
class Transition:
    status: str
    alert_id: str | None
    event_id: str | None
    at: datetime
    acquisition_seconds: float | None
    processing_seconds: float | None
    finalization_seconds: float | None = None
    window_start: datetime | None = None
    window_end: datetime | None = None


@dataclass(frozen=True)
class _Pending:
    start: Observation
    end: Observation
    alert_id: str | None


@dataclass(frozen=True)
class ReplayState:
    scope: IdentityScope
    participant: str
    min_gap_seconds: int
    allowed_lateness_seconds: int
    last: Observation | None = None
    last_arrived_at: datetime | None = None
    last_tick: datetime | None = None
    max_event_at: datetime | None = None
    alerted: bool = False
    pending: tuple[_Pending, ...] = ()
    dropped_late: int = 0  # legacy fixture counter; unsupported late receipts now raise

    def __post_init__(self):
        if self.min_gap_seconds <= 0 or self.allowed_lateness_seconds < 0:
            raise ValueError("gap threshold must be positive and lateness nonnegative")
        if not isinstance(self.scope, IdentityScope):
            raise ValueError("scope must be an IdentityScope")
        # Reuse the GS-05 participant validation, not a competing identity rule.
        episode_id(self.scope, (self.participant,),
                   (Observation(datetime(2000, 1, 1, tzinfo=timezone.utc), "validation"),), kind="alert")


def censor(state: ReplayState, *, at: datetime) -> tuple[ReplayState, tuple[Transition, ...]]:
    """Reject open-episode censoring without a verified source window.

    Replay-clock elapsed time cannot establish right-censoring. Empty states
    remain idempotently evictable; this API has no source-window proof input.
    """
    at = _utc(at)
    if state.last_tick is not None and at < state.last_tick:
        raise ValueError("replay clock cannot move backwards")
    if state.last is not None:
        raise ValueError("cannot censor without verified source window and GS-06 coverage")
    return replace(state, last_tick=at), ()


def step(state: ReplayState, arrivals: tuple[tuple[Observation, datetime], ...] | list[tuple[Observation, datetime]],
         *, at: datetime) -> tuple[ReplayState, tuple[Transition, ...]]:
    """Advance replay clock; idle time fires provisional timers but not the watermark.

    Arrivals must be strictly ordered by event time (exact duplicates excepted).
    This slice cannot reconcile earlier or same-time conflicting evidence, so
    it raises rather than silently dropping evidence or editing an old alert.
    """
    at = _utc(at)
    if state.last_tick is not None and at < state.last_tick:
        raise ValueError("replay clock cannot move backwards")
    out: list[Transition] = []
    trigger_acquired = at
    for observation, acquired in arrivals:
        if not isinstance(observation, Observation):
            raise ValueError("arrival must contain an Observation")
        acquired = _utc(acquired)
        if acquired > at or (state.last_tick is not None and acquired < state.last_tick):
            raise ValueError("arrival must belong to this replay tick")
        trigger_acquired = acquired
        if state.last is not None and observation == state.last:
            continue
        if state.last is not None and observation.at < state.last.at:
            raise ValueError("out-of-order receipt unsupported by fixture replay")
        if state.last is not None and observation.at == state.last.at:
            raise ValueError("same-time conflict unsupported by fixture replay")
        pending = state.pending
        if state.last is not None:
            duration = (observation.at - state.last.at).total_seconds()
            alert_id = (episode_id(state.scope, (state.participant,), (state.last,), kind="alert")
                        if state.alerted else None)
            if duration > state.min_gap_seconds:
                pending += (_Pending(state.last, observation, alert_id),)
            elif alert_id is not None:
                out.append(Transition("retracted", alert_id, None, at, duration,
                                      (at - acquired).total_seconds(),
                                      window_start=state.last.at, window_end=observation.at))
        state = replace(state, last=observation, last_arrived_at=acquired,
                        max_event_at=observation.at, alerted=False, pending=pending)
    if state.max_event_at is not None:
        watermark = state.max_event_at - timedelta(seconds=state.allowed_lateness_seconds)
        ready = tuple(p for p in state.pending if p.end.at <= watermark)
        for p in ready:
            alert_id = p.alert_id or episode_id(
                state.scope, (state.participant,), (p.start,), kind="alert")
            out.append(Transition("unknown", alert_id, None, at,
                                  (p.end.at - p.start.at).total_seconds(),
                                  (at - trigger_acquired).total_seconds(),
                                  window_start=p.start.at, window_end=p.end.at))
        state = replace(state, pending=tuple(p for p in state.pending if p.end.at > watermark))
    if state.last is not None and not state.alerted:
        assert state.last_arrived_at is not None
        due = state.last_arrived_at + timedelta(seconds=state.min_gap_seconds)
        if at > due:
            alert = episode_id(state.scope, (state.participant,), (state.last,), kind="alert")
            out.append(Transition("provisional", alert, None, at,
                                  (at - state.last_arrived_at).total_seconds(), 0,
                                  window_start=state.last.at))
            state = replace(state, alerted=True)
    return replace(state, last_tick=at), tuple(out)
