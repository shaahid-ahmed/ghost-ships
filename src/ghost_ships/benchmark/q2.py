"""Bounded Python-reference measurements of the actual GS-07 close-pairs detector."""
import argparse
import hashlib
import json
from pathlib import Path
import re

from ghost_ships.detectors import close_pairs as cp
from .run import report, timed


def _canonical(rows):
    return sorted(json.dumps(row, sort_keys=True, allow_nan=False, separators=(",", ":")) for row in rows)


def _fix_dict(f):
    return dict(
        mmsi=f.mmsi,
        t=f.t,
        lat=f.lat,
        lon=f.lon,
        sog=f.sog,
        row_id=f.row_id,
        same_time_conflict=f.same_time_conflict,
        source_snapshot=f.source_snapshot,
    )


def input_hash(fixes):
    rows = [_fix_dict(f) for f in fixes]
    return hashlib.sha256(json.dumps(_canonical(rows)).encode()).hexdigest()


def _segment_dict(seg):
    out = {}
    for k, v in vars(seg).items():
        out[k] = list(v) if isinstance(v, tuple) else v
    return out


def _python(fixes, params, window_start, window_end):
    closed, carry_out, _profile, _audit = cp.extract_window(
        fixes, params, window_start, window_end, None
    )
    return [_segment_dict(s) for s in (*closed, *carry_out.open_segments)]


def run(fixes, cfg, *, engine, population, source_snapshot, window_start,
        window_end, max_rows, repetitions):
    """Materialize and compare complete GS-07 segment dictionaries, including open segments.

    Oracle generation is outside the timer, and primes the Python code path.
    These are warm computation measurements on already-loaded bounded inputs;
    neither engine startup nor source-file I/O is included in the repeated timer.
    """
    if engine != "python" or population not in {"synthetic", "development"}:
        raise ValueError("Choose python engine and an explicitly non-holdout population")
    if type(max_rows) is not int or max_rows < 1 or type(repetitions) is not int or repetitions < 3:
        raise ValueError("Positive row cap and at least three repetitions required")
    if not isinstance(source_snapshot, str) or not re.fullmatch("[0-9a-f]{64}", source_snapshot):
        raise ValueError("Source snapshot SHA-256 required")
    if type(window_start) is not int or type(window_end) is not int or window_end <= window_start:
        raise ValueError("Explicit increasing epoch-second bounds required")
    rows = []
    for f in fixes:
        if len(rows) >= max_rows:
            raise ValueError("Input exceeds the declared bounded row cap")
        rows.append(f)
    params = cp.ClosePairParams.from_config(cfg)
    scope = dict(
        source_snapshot=source_snapshot,
        window_start=window_start,
        window_end=window_end,
    )
    expected, oracle_s = timed(_python, rows, params, window_start, window_end)
    expected = _canonical(expected)
    metadata = dict(
        engine=engine,
        engine_version="stdlib reference",
        cores=1,
        population=population,
        detector="close_pairs",
        input_rows=len(rows),
        input_sha256=input_hash(rows),
        source_snapshot=source_snapshot,
        config_sha256=hashlib.sha256(json.dumps(cfg, sort_keys=True, allow_nan=False).encode()).hexdigest(),
        scope=scope,
        output_sha256=hashlib.sha256(json.dumps(expected).encode()).hexdigest(),
        timing_scope="warm detector computation plus full segment collection/serialization",
        self_consistency_parity=False,
        independent_oracle=False,
        memory_limit_enforced=False,
    )
    workload = lambda: _canonical(_python(rows, params, window_start, window_end))
    result = report(workload, expected, repetitions=repetitions, metadata=metadata)
    result["metadata"]["self_consistency_parity"] = result["status"] == "ok"
    result.update(
        oracle_seconds=oracle_s,
        input_setup_seconds=0.0,
        limits=[
            "No source I/O or cold-cache measurement in the repeated timer.",
            "Self-consistency check only: compares Python reference against itself, not an independent oracle.",
            "GS-07 contact search is Python-only; no distributed Spark implementation exists.",
        ],
    )
    return result


def _epoch_seconds(v):
    if type(v) is int:
        return v
    if isinstance(v, str):
        from datetime import datetime, timezone

        dt = datetime.fromisoformat(v.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    raise ValueError("Epoch seconds or ISO-8601 UTC timestamp required")


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("engine", choices=["python"])
    p.add_argument("input", help="Private synthetic/development fix packet JSON")
    p.add_argument("--config", required=True)
    for name in ("max-rows", "max-bytes", "repetitions", "cores", "memory-mb"):
        p.add_argument("--" + name, type=int, required=True)
    a = p.parse_args(argv)
    if min(a.max_bytes, a.cores, a.memory_mb) <= 0 or a.cores != 1:
        p.error("Positive caps required; the Python reference uses one core")
    with Path(a.input).open("rb") as f:
        blob = f.read(a.max_bytes + 1)
    if len(blob) > a.max_bytes:
        p.error("Input exceeds byte cap")
    packet = json.loads(blob)
    import yaml

    cfg = yaml.safe_load(Path(a.config).read_text())
    result = run(
        (cp.Fix(**r) for r in packet["fixes"]),
        cfg,
        engine=a.engine,
        population=packet["population"],
        source_snapshot=packet["source_snapshot"],
        window_start=_epoch_seconds(packet["window_start"]),
        window_end=_epoch_seconds(packet["window_end"]),
        max_rows=a.max_rows,
        repetitions=a.repetitions,
    )
    result["startup_seconds"] = 0.0
    result["packet_sha256"] = hashlib.sha256(blob).hexdigest()
    print(json.dumps(result, sort_keys=True, allow_nan=False))
    return int(result["status"] != "ok")


if __name__ == "__main__":
    raise SystemExit(main())
