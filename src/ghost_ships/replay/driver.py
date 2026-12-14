"""GS-09 file-source replay driver, source-window verification and checkpoint.

Reads a persisted GS-05 silver ``heard_at`` day (the frozen 15-column contract
from :mod:`ghost_ships.lake.silver_day`) and feeds its receipts, in strict
source-event-time order, through the pure single-MMSI replay state in
:mod:`ghost_ships.replay.state`. One ``ReplayState`` is kept per MMSI.

Three Lane-S-owned pieces live here; none of GS-06 is implemented:

1. **File source** — :func:`read_heard_at_day` reads the persisted Parquet day,
   validates the exact frozen schema, and returns typed receipts.
2. **Source-window verification** — the scope is bound to the single verified
   ``source_snapshot``; mixed snapshots are rejected, a declared expected
   snapshot is enforced, and because every ``alert_id`` is an ``episode_id``
   under that scope, a changed source can never silently reuse an id.
3. **Durable checkpoint/restore** — :func:`save_checkpoint` / :func:`load_checkpoint`
   persist per-MMSI state, the window cursor and the already-emitted alert ids
   so a replay resumes without re-emitting or mutating past alerts.

Window-length invariance (mirroring the GS-06 chunk-parity property): receipts
are grouped into contiguous event-time windows only for batching/checkpointing;
each receipt is applied as its own replay tick and the single trailing flush
tick is global, so the ordered transitions and final per-MMSI state do not
depend on ``window_seconds``.

Every emitted transition is ``provisional``/``unknown``/``retracted`` and is
labelled ``pending_gs06`` with ``canonical_event_id = None`` and
``coverage_status = "pending_gs06"``. No ``final``/``censored``/canonical event
is emitted here; that is GS-06's lane (see
``docs/gs09_gs06_integration_contract.md``).
"""
from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import tempfile

from ghost_ships.detectors.coverage_gaps import DETECTOR, DETECTOR_VERSION
from ghost_ships.lake.event_identity import IdentityScope, Observation, episode_id
from ghost_ships.replay import state as _state_mod
from ghost_ships.replay.state import ReplayState, Transition, step

# Frozen GS-05 silver heard_at contract (15 columns), mirrored from
# ghost_ships.lake.silver_day._SCHEMA["heard_at"]. Order and simple types must match.
FROZEN_HEARD_AT_COLUMNS: tuple[tuple[str, str], ...] = (
    ("date", "string"), ("source_date", "string"), ("source_file", "string"),
    ("source_sha256", "string"), ("source_row_key", "string"),
    ("source_snapshot", "string"), ("schema_version", "string"), ("mmsi", "string"),
    ("event_time_utc", "timestamp"), ("longitude", "double"), ("latitude", "double"),
    ("has_valid_position", "boolean"), ("qc_flags", "array<string>"),
    ("same_time_conflict", "boolean"), ("duplicate_multiplicity", "bigint"),
)

PENDING_GS06 = "pending_gs06"


def _arrow_schema():
    import pyarrow as pa
    return pa.schema([
        ("date", pa.string()), ("source_date", pa.string()), ("source_file", pa.string()),
        ("source_sha256", pa.string()), ("source_row_key", pa.string()),
        ("source_snapshot", pa.string()), ("schema_version", pa.string()),
        ("mmsi", pa.string()), ("event_time_utc", pa.timestamp("us", tz="UTC")),
        ("longitude", pa.float64()), ("latitude", pa.float64()),
        ("has_valid_position", pa.bool_()), ("qc_flags", pa.list_(pa.string())),
        ("same_time_conflict", pa.bool_()), ("duplicate_multiplicity", pa.int64()),
    ])


def __getattr__(name):  # module-level lazy attribute
    if name == "HEARD_AT_ARROW_SCHEMA":
        return _arrow_schema()
    raise AttributeError(name)


@dataclass(frozen=True)
class Receipt:
    """One silver ``heard_at` row reduced to what the replay timeline needs."""
    mmsi: str
    event_time_utc: datetime
    source_row_key: str
    source_snapshot: str

    def observation(self) -> Observation:
        # Reuse the physical source row key as the deterministic evidence ref.
        return Observation(self.event_time_utc, self.source_row_key)


@dataclass(frozen=True)
class VerifiedSource:
    """A source day bound to exactly one verified snapshot and an id scope."""
    source_snapshot: str
    scope: IdentityScope


def _is_timestamp(dtype) -> bool:
    import pyarrow as pa
    return pa.types.is_timestamp(dtype)


def _validate_schema(schema) -> None:
    import pyarrow as pa
    names = list(schema.names)
    expected = [c[0] for c in FROZEN_HEARD_AT_COLUMNS]
    if names != expected:
        raise ValueError("source is not the frozen silver heard_at 15-column contract")
    checks = {
        "string": pa.types.is_string, "double": pa.types.is_floating,
        "boolean": pa.types.is_boolean, "bigint": pa.types.is_int64,
    }
    for col, simple in FROZEN_HEARD_AT_COLUMNS:
        dtype = schema.field(col).type
        if simple == "timestamp":
            # GS-05 writes event_time_utc under a UTC Spark session; depending on
            # spark.sql.parquet.outputTimestampType it lands as timestamp[us]/[ns],
            # tz-aware UTC OR tz-naive (INT96). All denote the same UTC instant, so
            # accept any precision with tz UTC or None; read_heard_at_day stamps UTC.
            if not _is_timestamp(dtype) or (dtype.tz not in (None, "UTC")):
                raise ValueError("source is not the frozen silver heard_at contract: event_time_utc")
        elif simple == "array<string>":
            if not pa.types.is_list(dtype) or not pa.types.is_string(dtype.value_type):
                raise ValueError("source is not the frozen silver heard_at contract: qc_flags")
        elif not checks[simple](dtype):
            raise ValueError(f"source is not the frozen silver heard_at contract: {col}")


def read_heard_at_day(path, *, config_hash: str, detector: str = DETECTOR,
                      detector_version: str = DETECTOR_VERSION,
                      expected_snapshot: str | None = None
                      ) -> tuple[VerifiedSource, tuple[Receipt, ...]]:
    """Read and verify one persisted silver ``heard_at`` day.

    Validates the exact frozen schema, binds the single ``source_snapshot``
    (mixed snapshots raise), enforces a declared ``expected_snapshot`` when
    given, and returns deterministically ordered receipts plus the verified,
    scope-bound source. No GS-06 logic runs.
    """
    import pyarrow.parquet as pq

    table = pq.read_table(str(path))
    _validate_schema(table.schema)
    rows = table.to_pylist()
    snapshots = {r["source_snapshot"] for r in rows}
    if len(snapshots) > 1:
        raise ValueError("day contains mixed source snapshots; refusing to replay")
    snapshot = next(iter(snapshots)) if snapshots else (expected_snapshot or "")
    if expected_snapshot is not None and snapshot != expected_snapshot:
        raise ValueError("day source_snapshot differs from the expected source snapshot")
    scope = IdentityScope(snapshot, config_hash, detector, detector_version)
    receipts = []
    for r in rows:
        t = r["event_time_utc"]
        if t.tzinfo is None:
            t = t.replace(tzinfo=timezone.utc)
        receipts.append(Receipt(str(r["mmsi"]), t.astimezone(timezone.utc),
                                str(r["source_row_key"]), str(r["source_snapshot"])))
    receipts.sort(key=lambda x: (x.mmsi, x.event_time_utc, x.source_row_key))
    return VerifiedSource(snapshot, scope), tuple(receipts)


# --- Replay engine (window-invariant), source-bound alerts, pending_gs06 only ---


@dataclass(frozen=True)
class ReplayAlert:
    """One emitted replay transition, bound to the verified source snapshot and
    explicitly deferred to GS-06 (no coverage, no canonical final)."""
    mmsi: str
    status: str                       # provisional | unknown | retracted
    alert_id: str | None
    window_start: datetime | None
    window_end: datetime | None
    acquisition_seconds: float | None
    source_snapshot: str
    at: datetime
    pending_gs06: bool = True
    coverage_status: str = PENDING_GS06
    canonical_event_id: None = None
    event_id: None = None


@dataclass(frozen=True)
class Checkpoint:
    """Durable, resumable replay position: per-MMSI state, window cursor and the
    fingerprints of already-emitted alerts (so a resume cannot re-emit them)."""
    source_snapshot: str
    config_hash: str
    detector: str
    detector_version: str
    min_gap_seconds: int
    allowed_lateness_seconds: int
    base_clock: datetime
    window_seconds: int
    min_event: datetime | None
    flush_at: datetime | None
    next_window: int
    states: dict = field(default_factory=dict)
    emitted: tuple[str, ...] = ()


@dataclass(frozen=True)
class ReplayResult:
    alerts: tuple[ReplayAlert, ...]
    checkpoint: Checkpoint

    @property
    def states(self) -> dict:
        return self.checkpoint.states


def _alert_key(a: ReplayAlert):
    return (a.mmsi, a.window_start.isoformat() if a.window_start else "",
            a.window_end.isoformat() if a.window_end else "", a.status, a.alert_id or "")


def _fingerprint(a: ReplayAlert) -> str:
    return "|".join(_alert_key(a))


def _to_alert(mmsi: str, t: Transition, snapshot: str) -> ReplayAlert:
    if t.status in ("final", "censored"):
        raise AssertionError("replay must not emit a GS-06 final/censored event")
    if t.event_id is not None or t.finalization_seconds is not None:
        raise AssertionError("replay must not finalize; GS-06 owns canonical ids")
    return ReplayAlert(mmsi, t.status, t.alert_id, t.window_start, t.window_end,
                       t.acquisition_seconds, snapshot, t.at)


def _plan(receipts: tuple[Receipt, ...], base_clock: datetime, window_seconds: int):
    if window_seconds <= 0:
        raise ValueError("window_seconds must be positive")
    if not receipts:
        return [], None, None
    min_e = min(r.event_time_utc for r in receipts)
    max_e = max(r.event_time_utc for r in receipts)
    buckets: dict[int, list[Receipt]] = {}
    for r in receipts:
        idx = int((r.event_time_utc - min_e).total_seconds() // window_seconds)
        buckets.setdefault(idx, []).append(r)
    windows = [sorted(buckets[i], key=lambda r: (r.mmsi, r.event_time_utc, r.source_row_key))
               for i in sorted(buckets)]
    return windows, min_e, base_clock + (max_e - min_e)


def _process_window(window, states: dict, scope: IdentityScope, cp: Checkpoint) -> list[ReplayAlert]:
    out: list[ReplayAlert] = []
    for r in window:
        st = states.get(r.mmsi)
        if st is None:
            st = ReplayState(scope, r.mmsi, cp.min_gap_seconds, cp.allowed_lateness_seconds)
        arrival = cp.base_clock + (r.event_time_utc - cp.min_event)
        st, transitions = step(st, [(r.observation(), arrival)], at=arrival)
        states[r.mmsi] = st
        out += [_to_alert(r.mmsi, t, scope.source_snapshot) for t in transitions]
    return out


def _flush(states: dict, cp: Checkpoint) -> list[ReplayAlert]:
    out: list[ReplayAlert] = []
    for mmsi in sorted(states):
        st, transitions = step(states[mmsi], (), at=cp.flush_at)
        states[mmsi] = st
        out += [_to_alert(mmsi, t, cp.source_snapshot) for t in transitions]
    return out


def _require_source_scope(verified: VerifiedSource, checkpoint: Checkpoint, windows) -> None:
    scope = verified.scope
    if verified.source_snapshot != scope.source_snapshot:
        raise ValueError("verified source snapshot differs from identity scope")
    if (scope.source_snapshot, scope.config_hash, scope.detector, scope.detector_version) != (
            checkpoint.source_snapshot, checkpoint.config_hash, checkpoint.detector,
            checkpoint.detector_version):
        raise ValueError("checkpoint source/configuration scope differs from verified source")
    if any(r.source_snapshot != verified.source_snapshot for window in windows for r in window):
        raise ValueError("receipt source snapshot differs from verified source")


def advance(verified: VerifiedSource, windows, checkpoint: Checkpoint, *,
            count: int | None = None, flush: bool = False) -> tuple[tuple[ReplayAlert, ...], Checkpoint]:
    """Process windows ``[next_window : next_window+count)`` from a checkpoint.

    State is carried forward; a trailing global flush tick is applied only when
    ``flush`` is set and every window has been consumed. Already-emitted alerts
    (by fingerprint) are never re-emitted; a repeat is a hard error.
    """
    _require_source_scope(verified, checkpoint, windows)
    states = dict(checkpoint.states)
    start = checkpoint.next_window
    stop = len(windows) if count is None else min(len(windows), start + count)
    out: list[ReplayAlert] = []
    for i in range(start, stop):
        out += _process_window(windows[i], states, verified.scope, checkpoint)
    did_flush = flush and stop >= len(windows) and checkpoint.flush_at is not None
    if did_flush:
        out += _flush(states, checkpoint)
    emitted = set(checkpoint.emitted)
    for a in out:
        fp = _fingerprint(a)
        if fp in emitted:
            raise AssertionError("resume re-emitted an already-emitted alert")
        emitted.add(fp)
    new_cp = replace(checkpoint, next_window=stop, states=states, emitted=tuple(sorted(emitted)))
    return tuple(out), new_cp


def initial_checkpoint(verified: VerifiedSource, *, min_gap_seconds: int,
                       allowed_lateness_seconds: int, base_clock: datetime,
                       window_seconds: int, min_event, flush_at) -> Checkpoint:
    scope = verified.scope
    return Checkpoint(verified.source_snapshot, scope.config_hash, scope.detector,
                      scope.detector_version, min_gap_seconds, allowed_lateness_seconds,
                      base_clock, window_seconds, min_event, flush_at, 0, {}, ())


def replay_day(verified: VerifiedSource, receipts: tuple[Receipt, ...], *,
               min_gap_seconds: int, allowed_lateness_seconds: int,
               base_clock: datetime, window_seconds: int) -> ReplayResult:
    """Drive the per-MMSI replay state over one verified source day.

    Receipts are grouped into contiguous ``window_seconds`` event-time windows
    only for batching/checkpointing; the ordered alerts and final per-MMSI state
    are invariant to ``window_seconds``.
    """
    windows, min_e, flush_at = _plan(receipts, base_clock, window_seconds)
    cp = initial_checkpoint(verified, min_gap_seconds=min_gap_seconds,
                            allowed_lateness_seconds=allowed_lateness_seconds,
                            base_clock=base_clock, window_seconds=window_seconds,
                            min_event=min_e, flush_at=flush_at)
    alerts, cp = advance(verified, windows, cp, flush=True)
    return ReplayResult(tuple(sorted(alerts, key=_alert_key)), cp)


def plan_windows(receipts: tuple[Receipt, ...], base_clock: datetime, window_seconds: int):
    """Public: partition receipts into contiguous event-time windows.

    Returns ``(windows, min_event, flush_at)``. Window length affects batching
    and checkpoint cadence only, never the replay result.
    """
    return _plan(receipts, base_clock, window_seconds)


# --- Exact eligible-batch parity (GS-09 acceptance) ------------------------------
#
# An INDEPENDENT, declarative recomputation of what the stateful, windowed
# replay engine above must emit over the SAME eligible receipts. It shares no
# code with ``replay_day``/``step``: it derives candidate gaps directly from the
# per-MMSI event-time sequence, so agreement between the two cross-checks the
# state machine against the intended gap semantics (not merely one windowing
# against another, which ``window_length`` invariance already covers).
#
# It reproduces exactly the ``replay_day`` semantics, which emit only:
#   * ``unknown`` — a closed candidate gap (a consecutive same-MMSI pair whose
#     source-event silence strictly exceeds ``min_gap_seconds``) once the
#     per-MMSI event-time watermark has advanced ``allowed_lateness_seconds``
#     past the gap's end. Its ``alert_id`` is the stable kind="alert" episode_id
#     from the gap-start observation; if an idle-tick provisional preceded it,
#     the same ID is reused.
#   * ``provisional`` — the trailing open candidate for an MMSI's last event,
#     emitted only when the GLOBAL event timeline extends strictly more than
#     ``min_gap_seconds`` past that last event (the flush-tick timer).
# It never emits ``retracted`` (that needs an idle tick before a short return,
# which a file replay does not produce) or any ``final``/``censored``/canonical
# event. Everything stays ``pending_gs06``; coverage/finalization is GS-06's.


def _parity_key(a: "ReplayAlert"):
    """Identity/semantic fingerprint of an alert, independent of the replay
    clock (``at``) and in-memory emission timing — the thing batch parity is
    defined over."""
    return (a.mmsi, a.status, a.alert_id or "",
            a.window_start.isoformat() if a.window_start else "",
            a.window_end.isoformat() if a.window_end else "",
            a.source_snapshot, a.pending_gs06, a.coverage_status,
            a.canonical_event_id, a.event_id)


def _batch_key(mmsi, status, alert_id, window_start, window_end, snapshot):
    return (mmsi, status, alert_id or "",
            window_start.isoformat() if window_start else "",
            window_end.isoformat() if window_end else "",
            snapshot, True, PENDING_GS06, None, None)


def replay_parity_keys(result: "ReplayResult"):
    """Normalise a replay result to the sorted parity fingerprints to compare."""
    return sorted(_parity_key(a) for a in result.alerts)


def batch_alerts(verified: VerifiedSource, receipts: tuple[Receipt, ...], *,
                 min_gap_seconds: int, allowed_lateness_seconds: int):
    """Independently compute the expected replay alert fingerprints for one
    verified source day of eligible receipts.

    Fails closed on the same cases the engine does (foreign snapshot, same-time
    conflict) so parity is asserted over the genuinely eligible batch. Closed
    ``unknown`` alerts receive the scope-bound ID from the gap-start Observation,
    identical to any prior provisional for that gap. Returns a sorted list of
    parity fingerprints comparable with :func:`replay_parity_keys`.
    """
    if min_gap_seconds <= 0 or allowed_lateness_seconds < 0:
        raise ValueError("gap threshold must be positive and lateness nonnegative")
    if any(r.source_snapshot != verified.source_snapshot for r in receipts):
        raise ValueError("receipt source snapshot differs from verified source")
    if not receipts:
        return []
    global_max = max(r.event_time_utc for r in receipts)
    by_mmsi: dict[str, list[Receipt]] = {}
    for r in receipts:
        by_mmsi.setdefault(r.mmsi, []).append(r)
    out = []
    for mmsi in sorted(by_mmsi):
        ordered = sorted(by_mmsi[mmsi], key=lambda r: (r.event_time_utc, r.source_row_key))
        events: list[Observation] = []
        for r in ordered:
            o = r.observation()
            if events and o == events[-1]:
                continue  # exact duplicate is idempotent, as in the engine
            if events and o.at == events[-1].at:
                raise ValueError("same-time conflict unsupported by fixture replay")
            events.append(o)
        last = events[-1]
        for a, b in zip(events, events[1:]):
            if (b.at - a.at).total_seconds() > min_gap_seconds and \
                    (last.at - b.at).total_seconds() >= allowed_lateness_seconds:
                alert_id = episode_id(verified.scope, (mmsi,), (a,), kind="alert")
                out.append(_batch_key(mmsi, "unknown", alert_id, a.at, b.at,
                                      verified.source_snapshot))
        if (global_max - last.at).total_seconds() > min_gap_seconds:
            alert_id = episode_id(verified.scope, (mmsi,), (last,), kind="alert")
            out.append(_batch_key(mmsi, "provisional", alert_id, last.at, None,
                                  verified.source_snapshot))
    return sorted(out)


# --- Durable checkpoint serialization (atomic write + fsync, JSON, stable) ---

_CKPT_VERSION = "gs09-replay-checkpoint-1"


def _iso(dt: datetime | None):
    return None if dt is None else dt.isoformat()


def _from_iso(value):
    return None if value is None else datetime.fromisoformat(value)


def _obs_to(o: Observation | None):
    return None if o is None else [o.at.isoformat(), o.evidence_ref]


def _obs_from(value):
    return None if value is None else Observation(datetime.fromisoformat(value[0]), value[1])


def _state_to(st: ReplayState) -> dict:
    return {
        "scope": [st.scope.source_snapshot, st.scope.config_hash, st.scope.detector,
                  st.scope.detector_version],
        "participant": st.participant,
        "min_gap_seconds": st.min_gap_seconds,
        "allowed_lateness_seconds": st.allowed_lateness_seconds,
        "last": _obs_to(st.last),
        "last_arrived_at": _iso(st.last_arrived_at),
        "last_tick": _iso(st.last_tick),
        "max_event_at": _iso(st.max_event_at),
        "alerted": st.alerted,
        "pending": [[_obs_to(p.start), _obs_to(p.end), p.alert_id] for p in st.pending],
        "dropped_late": st.dropped_late,
    }


def _state_from(d: dict) -> ReplayState:
    scope = IdentityScope(*d["scope"])
    pending = tuple(_state_mod._Pending(_obs_from(p[0]), _obs_from(p[1]), p[2])
                    for p in d["pending"])
    return ReplayState(
        scope, d["participant"], d["min_gap_seconds"], d["allowed_lateness_seconds"],
        last=_obs_from(d["last"]), last_arrived_at=_from_iso(d["last_arrived_at"]),
        last_tick=_from_iso(d["last_tick"]), max_event_at=_from_iso(d["max_event_at"]),
        alerted=d["alerted"], pending=pending, dropped_late=d["dropped_late"])


def _checkpoint_to(cp: Checkpoint) -> dict:
    return {
        "version": _CKPT_VERSION,
        "source_snapshot": cp.source_snapshot, "config_hash": cp.config_hash,
        "detector": cp.detector, "detector_version": cp.detector_version,
        "min_gap_seconds": cp.min_gap_seconds,
        "allowed_lateness_seconds": cp.allowed_lateness_seconds,
        "base_clock": _iso(cp.base_clock), "window_seconds": cp.window_seconds,
        "min_event": _iso(cp.min_event), "flush_at": _iso(cp.flush_at),
        "next_window": cp.next_window, "emitted": list(cp.emitted),
        "states": {mmsi: _state_to(st) for mmsi, st in cp.states.items()},
    }


def _checkpoint_from(d: dict) -> Checkpoint:
    if d.get("version") != _CKPT_VERSION:
        raise ValueError("unsupported replay checkpoint version")
    return Checkpoint(
        d["source_snapshot"], d["config_hash"], d["detector"], d["detector_version"],
        d["min_gap_seconds"], d["allowed_lateness_seconds"], _from_iso(d["base_clock"]),
        d["window_seconds"], _from_iso(d["min_event"]), _from_iso(d["flush_at"]),
        d["next_window"], {mmsi: _state_from(s) for mmsi, s in d["states"].items()},
        tuple(d["emitted"]))


def save_checkpoint(path, checkpoint: Checkpoint) -> None:
    """Atomically and durably persist a checkpoint as stable, sorted JSON."""
    path = Path(path)
    payload = json.dumps(_checkpoint_to(checkpoint), sort_keys=True, separators=(",", ":"))
    fd, tmp = tempfile.mkstemp(prefix=".ckpt-", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w") as stream:
            stream.write(payload)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, path)
    except BaseException:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise
    descriptor = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def load_checkpoint(path) -> Checkpoint:
    """Restore a checkpoint, reproducing identical per-MMSI state."""
    with open(path, encoding="utf-8") as stream:
        return _checkpoint_from(json.load(stream))
