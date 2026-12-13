"""Pure, bounded GS-05 event identity rules; not a replay engine or lake publisher.

All timestamps are timezone-aware UTC. A scope is immutable across a computation;
changing source bytes/config/detector creates a different identity namespace.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import re


_SHA = re.compile(r"[0-9a-f]{64}\Z")
_CONFIG_HASH = re.compile(r"(?:[0-9a-f]{16}|[0-9a-f]{64})\Z")
_MMSI = re.compile(r"[0-9]{9}\Z")


def _utc(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp must be timezone-aware UTC")
    return value.astimezone(timezone.utc)


@dataclass(frozen=True)
class IdentityScope:
    source_snapshot: str
    config_hash: str
    detector: str
    detector_version: str

    def __post_init__(self):
        if not isinstance(self.source_snapshot, str) or not _SHA.fullmatch(self.source_snapshot):
            raise ValueError("source_snapshot must be a lowercase SHA256")
        if not isinstance(self.config_hash, str) or not _CONFIG_HASH.fullmatch(self.config_hash):
            raise ValueError("config_hash must be a lowercase 16- or 64-digit hex digest")
        if not all(isinstance(x, str) and x.strip() for x in (self.detector, self.detector_version)):
            raise ValueError("detector and detector_version must be nonempty")


@dataclass(frozen=True)
class Observation:
    at: datetime
    evidence_ref: str

    def __post_init__(self):
        object.__setattr__(self, "at", _utc(self.at))
        if not isinstance(self.evidence_ref, str) or not self.evidence_ref.strip():
            raise ValueError("evidence_ref must be nonempty")


def episode_id(scope: IdentityScope, participants: tuple[str, ...],
               observations: tuple[Observation, ...], *, kind: str) -> str:
    """Anchor on ALL same-instant evidence; later observations cannot change an ID.

    Caller supplies only qualifying observations from the bounded episode. A newly
    discovered earlier/same-time observation after publication requires an alias,
    not a mutation of the published ID.
    """
    if kind not in {"alert", "event"}:
        raise ValueError("kind must be alert or event")
    people = tuple(sorted(set(participants)))
    if len(people) != len(participants):
        raise ValueError("participants must be unique")
    if not people or any(not isinstance(p, str) or not _MMSI.fullmatch(p) for p in people):
        raise ValueError("participants must be 9-digit strings")
    if not observations:
        raise ValueError("observations cannot be empty")
    earliest = min(o.at for o in observations)
    refs = sorted({o.evidence_ref for o in observations if o.at == earliest})
    payload = ["gs05-identity-v1", kind, scope.source_snapshot, scope.config_hash,
               scope.detector, scope.detector_version, people, earliest.isoformat(), refs]
    return hashlib.sha256(json.dumps(payload, separators=(",", ":")).encode()).hexdigest()


@dataclass(frozen=True)
class CarriedFix:
    participant: str
    observations: tuple[Observation, ...]
    unknown_since: date | None = None


@dataclass(frozen=True)
class DayCarry:
    """Bounded last instant per participant, including every conflicting row at it."""
    next_day: date
    latest: tuple[CarriedFix, ...] = ()

    @classmethod
    def empty(cls, first_day: date) -> DayCarry:
        return cls(first_day)


@dataclass(frozen=True)
class Bridge:
    participant: str
    previous: tuple[Observation, ...]
    current: tuple[Observation, ...]
    coverage_known: bool


@dataclass(frozen=True)
class DayTransition:
    carry: DayCarry
    bridges: tuple[Bridge, ...]


def advance_day(carry: DayCarry, source_day: date,
                receipts: list[tuple[str, Observation]] | None) -> DayTransition:
    """Advance exactly one UTC source day; None means missing, [] means verified empty.

    A bridge crossing any missing source day is unknown even when both endpoints
    exist. This is a state rule, not a detector claim about silence or coverage.
    """
    if type(source_day) is not date or source_day != carry.next_day:
        raise ValueError("source_day must be the next contiguous UTC day")
    next_day = source_day + timedelta(days=1)
    if receipts is None:
        return DayTransition(DayCarry(next_day, tuple(
            CarriedFix(f.participant, f.observations, f.unknown_since or source_day)
            for f in carry.latest)), ())
    by_person: dict[str, list[Observation]] = {}
    for participant, observation in receipts:
        if not isinstance(participant, str) or not _MMSI.fullmatch(participant):
            raise ValueError("participant must be a 9-digit string")
        if not isinstance(observation, Observation) or observation.at.date() != source_day:
            raise ValueError("receipt must belong to source_day in UTC")
        by_person.setdefault(participant, []).append(observation)
    latest = {f.participant: f for f in carry.latest}
    bridges = []
    for participant, group in sorted(by_person.items()):
        first = min(o.at for o in group)
        first_rows = tuple(sorted(set(o for o in group if o.at == first),
                                  key=lambda o: o.evidence_ref))
        last = max(o.at for o in group)
        last_rows = tuple(sorted(set(o for o in group if o.at == last),
                                 key=lambda o: o.evidence_ref))
        prior = latest.get(participant)
        if prior is not None:
            bridges.append(Bridge(participant, prior.observations, first_rows,
                                  prior.unknown_since is None))
        latest[participant] = CarriedFix(participant, last_rows)
    return DayTransition(DayCarry(next_day, tuple(latest[p] for p in sorted(latest))),
                         tuple(bridges))


@dataclass(frozen=True)
class PublishedFinal:
    """Immutable published identity. Preserve this record when late evidence arrives."""
    scope: IdentityScope
    participants: tuple[str, ...]
    observations: tuple[Observation, ...]

    @property
    def event_id(self) -> str:
        return episode_id(self.scope, self.participants, self.observations, kind="event")


@dataclass(frozen=True)
class FinalResolution:
    canonical_event_id: str
    event_date: date
    alert_to_event: tuple[tuple[str, str], ...]
    event_aliases: tuple[tuple[str, str], ...]
    new_final: bool


def finalize_window(scope: IdentityScope, participants: tuple[str, ...],
                    observations: tuple[Observation, ...], window_start: datetime,
                    window_end: datetime, *, alert_ids: tuple[str, ...] = (),
                    published: tuple[PublishedFinal, ...] = ()) -> FinalResolution:
    """Resolve a closed bounded episode; caller decides eligibility/lateness.

    End is exclusive. Future-only observations cannot alter the already closed
    window. If earlier or conflicting evidence arrives late, emit explicit aliases
    instead of rewriting old published IDs. This function performs no I/O.
    """
    start, end = _utc(window_start), _utc(window_end)
    if start >= end:
        raise ValueError("window_start must precede window_end")
    if any(o.at < start for o in observations):
        raise ValueError("observation precedes window_start; widen the merge window")
    bounded = tuple(o for o in observations if o.at < end)
    candidate = episode_id(scope, participants, bounded, kind="event")
    if any(not isinstance(a, str) or not _SHA.fullmatch(a) for a in alert_ids):
        raise ValueError("alert_ids must be lowercase SHA256 identifiers")
    old_ids = set()
    for old in published:
        if (old.scope != scope or tuple(sorted(set(old.participants))) !=
                tuple(sorted(set(participants))) or
                not all(start <= o.at < end for o in old.observations)):
            raise ValueError("published event must match scope, participants and closed window")
        old_ids.add(old.event_id)
    aliases = tuple(sorted((old_id, candidate) for old_id in old_ids if old_id != candidate))
    return FinalResolution(candidate, start.date(),
                           tuple((a, candidate) for a in sorted(set(alert_ids))),
                           aliases, candidate not in old_ids)
