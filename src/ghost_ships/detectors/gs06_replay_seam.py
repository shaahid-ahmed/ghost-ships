"""GS-06 side of the GS-09 -> GS-06 seam (draft): file-replay closed gaps become GS-06 events.

Owned by GS-06/T1. Kept out of ``ghost_ships.replay`` on purpose: the replay never emits
``final``, ``censored`` or a coverage state; this adapter does, and only from verified source
evidence (``docs/gs09_gs06_integration_contract.md``).

PO decision on #71/#15, implemented in ``replay.state`` by #78: a closed file-replay ``unknown``
carries ``alert_id = episode_id(scope, (mmsi,), (gap_start_observation,), kind="alert")``, reusing
the provisional's ID when one was emitted. A closed gap without an ``alert_id`` is refused
(``SeamError``) rather than mapped some other way.

Inputs: the replay's alerts, the same verified receipts (``HeardRow``: one silver ``heard_at``
row with its row key and position), and the verified source window and available days. For each
closed ``unknown`` the adapter checks, failing closed:
- alert snapshot, and scope config/detector, are this GS-06 detector's;
- the window is a closed gap between consecutive heard points of that MMSI in the receipts;
- ``alert_id`` equals the PO recipe over the gap's start observation.
It then classifies coverage with GS-06's own ``decide_coverage`` (via ``_classify``, the same
call ``coverage_gaps.detect`` makes, so ``unknown`` is kept wherever evidence is insufficient)
and resolves the canonical ID with ``finalize_window(alert_ids=(alert_id,))``. The verification
key (snapshot, MMSI, window_start, window_end) is checked, never used as the mapping key.

Every closed gap in the receipts is accounted for: either finalized from a replay alert, or
listed as ``held`` because the replay's own release rule withholds it (the MMSI's last event is
less than ``allowed_lateness_seconds`` past the gap end). A closed gap the replay should have
released but did not is an error, never silently dropped. Right-censoring uses the verified
``window_end`` (``coverage_gaps.censored_event``), not replay-clock time.

Per-run finalization metrics (PO decision on #81): ``metrics`` holds aggregate counts only, no
timing (GS-09 keeps ``finalization_seconds = None`` for file replays):
``closed_gaps`` (every closed gap in the verified receipts) = ``finalized`` + ``held``;
``by_coverage`` splits ``finalized`` over ``supported`` / ``coverage_drop`` / ``unknown``;
``censored`` counts right-censored silences at the verified window end; ``refused`` is always 0
in a returned result, because any refusal raises ``SeamError`` for the whole run instead of
dropping a gap. The counts carry no vessel identifiers.

Event records are ``coverage_gaps`` records (same geometry, evidence, limitations), with:
``event_id`` = canonical ``finalize_window`` ID (final), ``alert_id`` = replay alert ID,
``event_aliases``, and the oracle's own ID kept as ``oracle_event_id`` / ``oracle_alert_id`` for
exact parity with ``coverage_gaps.detect``.

Not handled (fails closed): same-time multi-row instants (the file replay itself fails closed on
them, so no replay alert exists to finalize), sub-second timestamps (GS-06 works in whole
seconds), receipts outside the verified window or on unavailable days, ``retracted`` (not a file
replay), and previously published finals (``published`` is always empty in this draft).
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from ghost_ships.detectors import coverage_gaps as cg
from ghost_ships.lake.event_identity import IdentityScope, Observation, episode_id, finalize_window

MISSING_ALERT_ID = ("closed file-replay unknown has no alert_id; the replay must mint the PO-decided "
                    "episode_id (#71/#15, #78) before the seam can finalize it")


class SeamError(ValueError):
    """The replay output and the verified receipts do not support a GS-06 event."""


@dataclass(frozen=True)
class HeardRow:
    """One verified silver heard_at row: what both the replay and GS-06 coverage need."""
    mmsi: str
    t: int                  # UTC epoch seconds
    row_key: str            # source_row_key, the replay's evidence ref
    lat: float | None
    lon: float | None


def _dt(t: int) -> datetime:
    return datetime.fromtimestamp(t, tz=timezone.utc)


def _epoch(value: datetime) -> int:
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise SeamError("replay window times must be timezone-aware UTC")
    t = int(value.timestamp())
    if _dt(t) != value:
        raise SeamError("replay window time is not a whole UTC second")
    return t


def as_replay_receipts(rows, source_snapshot: str):
    """The replay's view of the same rows, so both sides read one verified set."""
    from ghost_ships.replay.driver import Receipt
    return tuple(sorted((Receipt(r.mmsi, _dt(r.t), r.row_key, source_snapshot) for r in rows),
                        key=lambda x: (x.mmsi, x.event_time_utc, x.source_row_key)))


def _check_scope(scope, cfg):
    if not isinstance(scope, IdentityScope):
        raise SeamError("scope must be an IdentityScope")
    p = cg._params(cfg)
    chash = cg.config_hash(p)
    if (scope.config_hash, scope.detector, scope.detector_version) != (chash, cg.DETECTOR, cg.DETECTOR_VERSION):
        raise SeamError("scope is not this GS-06 detector, version and config")
    return p, chash


def _row_keys(rows, window_start, window_end, days):
    keys: dict[tuple[str, int], set[str]] = {}
    for r in rows:
        if type(r.t) is not int:
            raise SeamError("receipt time must be whole UTC epoch seconds")
        if not window_start <= r.t < window_end:
            raise SeamError("receipt outside the verified source window")
        if cg._day(r.t) not in days:
            raise SeamError("receipt on a day that is not a verified available day")
        keys.setdefault((r.mmsi, r.t), set()).add(r.row_key)
    conflicts = sum(1 for v in keys.values() if len(v) > 1)
    if conflicts:
        raise SeamError(f"{conflicts} same-time multi-row instant(s): the file replay fails closed on these, "
                        "so the seam cannot finalize them (coverage_gaps.detect would mark endpoint_conflict)")
    return {k: next(iter(v)) for k, v in keys.items()}


def finalize_replay(scope: IdentityScope, cfg: dict, rows, alerts, *, window_start: int,
                    window_end: int, available_days, allowed_lateness_seconds: int) -> dict:
    """GS-06 events for one verified file replay. Returns {"events", "held", "metrics"}."""
    p, chash = _check_scope(scope, cfg)
    if allowed_lateness_seconds < 0:
        raise SeamError("allowed_lateness_seconds must be nonnegative")
    days = set(available_days)
    rows = list(rows)
    key_at = _row_keys(rows, window_start, window_end, days)
    receipts = [cg.Receipt(r.mmsi, r.t, r.lat, r.lon) for r in rows]
    index = cg._PeerIndex(int(p["coverage_bin_minutes"] * 60))
    index.add(receipts)
    gaps, last = {}, {}
    for mmsi, points in cg._timeline(receipts).items():
        found, last[mmsi] = cg._gaps_from_points(mmsi, points, p["dark_gap_min_minutes"] * 60)
        for _, prev, nxt in found:
            gaps[(mmsi, prev[0])] = (prev, nxt)

    def alert_for(mmsi: str, t: int) -> str:
        return episode_id(scope, (mmsi,), (Observation(_dt(t), key_at[(mmsi, t)]),), kind="alert")

    events, released, provisional = [], set(), set()
    for a in alerts:
        if a.source_snapshot != scope.source_snapshot:
            raise SeamError("replay alert is bound to a different source snapshot")
        if a.status == "provisional":
            ts = _epoch(a.window_start)
            if a.mmsi not in last or last[a.mmsi][0] != ts or a.mmsi in provisional:
                raise SeamError("provisional alert does not start at its MMSI's last heard point")
            if a.alert_id != alert_for(a.mmsi, ts):
                raise SeamError("provisional alert_id is not the GS-05 episode_id of its start observation")
            provisional.add(a.mmsi)
            continue
        if a.status != "unknown":
            raise SeamError(f"replay status {a.status!r} is not expected from a file replay")
        if a.window_start is None or a.window_end is None:
            raise SeamError("closed replay gap without both window ends")
        ts, te = _epoch(a.window_start), _epoch(a.window_end)
        gap = gaps.get((a.mmsi, ts))
        if gap is None or gap[1][0] != te:
            raise SeamError("replay closed gap is not a closed gap in the verified receipts")
        if (a.mmsi, ts) in released:
            raise SeamError("replay closed gap emitted twice")
        if a.alert_id is None:
            raise SeamError(MISSING_ALERT_ID)
        if a.alert_id != alert_for(a.mmsi, ts):
            raise SeamError("closed-gap alert_id is not the PO-decided episode_id of the gap start")
        released.add((a.mmsi, ts))
        prev, nxt = gap
        coverage, evidence = cg._classify(a.mmsi, prev, nxt, p, index, window_start, window_end, days)
        start = Observation(a.window_start, key_at[(a.mmsi, ts)])
        res = finalize_window(scope, (a.mmsi,), (start,), a.window_start, a.window_end,
                              alert_ids=(a.alert_id,))
        rec = cg._event(a.mmsi, prev, nxt, p, chash, scope.source_snapshot, "final", coverage, evidence)
        if res.event_date.isoformat() != rec["event_date"]:
            raise SeamError("canonical event date differs from the GS-06 event date")
        rec.update(oracle_event_id=rec["event_id"], event_id=res.canonical_event_id,
                   alert_id=a.alert_id, event_aliases=[list(x) for x in res.event_aliases])
        events.append(rec)

    held = []
    for (mmsi, ts), (prev, nxt) in sorted(gaps.items()):
        withheld = last[mmsi][0] - nxt[0] < allowed_lateness_seconds
        if (mmsi, ts) in released and withheld:
            raise SeamError("replay released a gap its release rule withholds")
        if (mmsi, ts) not in released:
            if not withheld:
                raise SeamError("replay did not release a closed gap its release rule releases")
            held.append({"mmsi": mmsi, "window_start": cg._iso(prev[0]), "window_end": cg._iso(nxt[0])})

    for mmsi, point in sorted(last.items()):
        rec = cg.censored_event(mmsi, point, p, chash, scope.source_snapshot, window_end)
        if rec is not None:
            rec.update(oracle_alert_id=rec["alert_id"], alert_id=alert_for(mmsi, point[0]))
            events.append(rec)
    events.sort(key=cg.event_sort_key)
    finals = [e for e in events if e["status"] == "final"]
    by_coverage = {state: 0 for state in cg.COVERAGE_STATES}
    for e in finals:
        by_coverage[e["coverage_status"]] += 1
    metrics = {"closed_gaps": len(gaps), "finalized": len(finals), "held": len(held), "refused": 0,
               "censored": sum(e["status"] == "censored" for e in events), "by_coverage": by_coverage}
    if metrics["finalized"] + metrics["held"] != metrics["closed_gaps"]:
        raise SeamError("closed-gap accounting does not balance")
    return {"events": events, "held": held, "metrics": metrics}
