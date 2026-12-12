"""Pure, bounded GS-09 clock/state experiment; not a deployed file replay.

One MMSI, one ordered receipt stream. ``at`` and ``acquired_at`` are replay UTC;
Observation.at is source event UTC. No source timestamp is subtracted from a
replay wall-clock timestamp. ``at`` stands in for immediate in-memory emission,
not a measured sink acknowledgement. Callers retain ReplayState between steps;
there is no sink, durable checkpoint, detector coverage, multi-vessel watermark,
input manifest, or bounded pending-state horizon here.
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
    eligible_at: datetime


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
    dropped_late: int = 0

    def __post_init__(self):
        if self.min_gap_seconds <= 0 or self.allowed_lateness_seconds < 0:
            raise ValueError("gap threshold must be positive and lateness nonnegative")
        if not isinstance(self.scope, IdentityScope):
            raise ValueError("scope must be an IdentityScope")
        # Reuse the GS-05 participant validation, not a competing identity rule.
        episode_id(self.scope, (self.participant,),
                   (Observation(datetime(2000, 1, 1, tzinfo=timezone.utc), "validation"),), kind="alert")


def censor(state: ReplayState, *, at: datetime) -> tuple[ReplayState, tuple[Transition, ...]]:
    """Explicitly evict an open episode; no invented return or final event."""
    at = _utc(at)
    if state.last_tick is not None and at < state.last_tick:
        raise ValueError("replay clock cannot move backwards")
    out: tuple[Transition, ...] = ()
    if (state.last is not None and state.last_arrived_at is not None
            and (at - state.last_arrived_at).total_seconds() > state.min_gap_seconds):
        alert = episode_id(state.scope, (state.participant,), (state.last,), kind="alert")
        out = (Transition("censored", alert, None, at, None, 0,
                          window_start=state.last.at),)
    return replace(state, last=None, last_arrived_at=None, alerted=False, last_tick=at), out


def step(state: ReplayState, arrivals: tuple[tuple[Observation, datetime], ...] | list[tuple[Observation, datetime]],
         *, at: datetime) -> tuple[ReplayState, tuple[Transition, ...]]:
    """Advance replay clock; idle time fires provisional timers but not the watermark.

    Arrivals must be ordered by event time; a late earlier/equal timestamp is
    dropped rather than silently editing a published alert. This small slice
    does not buffer/reconcile out-of-order or same-time conflicting evidence.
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
        if state.last is not None and observation.at <= state.last.at:
            state = replace(state, dropped_late=state.dropped_late + 1)
            continue
        pending = state.pending
        if state.last is not None and (observation.at - state.last.at).total_seconds() > state.min_gap_seconds:
            alert_id = (episode_id(state.scope, (state.participant,), (state.last,), kind="alert")
                        if state.alerted else None)
            pending += (_Pending(state.last, observation, alert_id, acquired),)
        state = replace(state, last=observation, last_arrived_at=acquired,
                        max_event_at=observation.at, alerted=False, pending=pending)
    if state.max_event_at is not None:
        watermark = state.max_event_at - timedelta(seconds=state.allowed_lateness_seconds)
        ready = tuple(p for p in state.pending if p.end.at <= watermark)
        for p in ready:
            final_id = episode_id(state.scope, (state.participant,), (p.start,), kind="event")
            out.append(Transition("final", p.alert_id, final_id, at,
                                  (p.end.at - p.start.at).total_seconds(),
                                  (at - trigger_acquired).total_seconds(),
                                  (at - p.eligible_at).total_seconds(), p.start.at, p.end.at))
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
