"""Bounded Python-reference measurements of the actual GS-08 identity-evidence detector."""
import argparse
import hashlib
import json
from pathlib import Path
import re

from ghost_ships.detectors import identity_evidence as ie
from .run import report, timed


_SECTIONS = (
    "duplicates",
    "conflicts",
    "speed_edges",
    "isolated_jumps",
    "multi_track",
    "split_patterns",
)


def _canonical(obj):
    if not any(k in obj for k in _SECTIONS):
        return [json.dumps(obj, sort_keys=True, allow_nan=False, separators=(",", ":"))]
    out = []
    for sec in _SECTIONS:
        for rec in obj.get(sec, ()):
            out.append(f"{sec}:{json.dumps(rec, sort_keys=True, allow_nan=False, separators=(',', ':'))}")
    return sorted(out)


def input_hash(rows):
    canon = sorted(json.dumps(r, sort_keys=True, allow_nan=False, separators=(",", ":")) for r in rows)
    return hashlib.sha256(json.dumps(canon).encode()).hexdigest()


def _python(rows, params, max_rows, window):
    return ie.check_identity_evidence(rows, params, max_records=max_rows, window=window)


def run(rows, cfg, *, engine, population, source_snapshot, window, max_rows, repetitions):
    """Materialize and compare complete GS-08 output dictionaries.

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
    staged = []
    for r in rows:
        if len(staged) >= max_rows:
            raise ValueError("Input exceeds the declared bounded row cap")
        staged.append(r)
    params = ie.params_from_config(cfg)
    expected, oracle_s = timed(_python, staged, params, max_rows, window)
    expected = _canonical(expected)
    metadata = dict(
        engine=engine,
        engine_version="stdlib reference",
        cores=1,
        population=population,
        detector="identity_evidence",
        input_rows=len(staged),
        input_sha256=input_hash(staged),
        source_snapshot=source_snapshot,
        config_sha256=hashlib.sha256(json.dumps(cfg, sort_keys=True, allow_nan=False).encode()).hexdigest(),
        scope=dict(source_snapshot=source_snapshot, window=list(window) if window else None),
        output_sha256=hashlib.sha256(json.dumps(expected).encode()).hexdigest(),
        timing_scope="warm detector computation plus full output serialization",
        self_consistency_parity=False,
        independent_oracle=False,
        memory_limit_enforced=False,
    )
    workload = lambda: _canonical(_python(staged, params, max_rows, window))
    result = report(workload, expected, repetitions=repetitions, metadata=metadata)
    result["metadata"]["self_consistency_parity"] = result["status"] == "ok"
    result.update(
        oracle_seconds=oracle_s,
        input_setup_seconds=0.0,
        limits=[
            "No source I/O or cold-cache measurement in the repeated timer.",
            "Self-consistency check only: compares Python reference against itself, not an independent oracle.",
            "Memory limit is not enforced in Python; driver-only CPU/RSS accounting.",
            "Spark identity-evidence path is not wired into this runner yet.",
        ],
    )
    return result


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("engine", choices=["python"])
    p.add_argument("input", help="Private synthetic/development silver-position packet JSON")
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
    if ("window_start" in packet) != ("window_end" in packet):
        p.error("Both window_start and window_end are required together")
    window = (packet["window_start"], packet["window_end"]) if "window_start" in packet else None
    result = run(
        packet["rows"],
        cfg,
        engine=a.engine,
        population=packet["population"],
        source_snapshot=packet["source_snapshot"],
        window=window,
        max_rows=a.max_rows,
        repetitions=a.repetitions,
    )
    result["startup_seconds"] = 0.0
    result["packet_sha256"] = hashlib.sha256(blob).hexdigest()
    print(json.dumps(result, sort_keys=True, allow_nan=False))
    return int(result["status"] != "ok")


if __name__ == "__main__":
    raise SystemExit(main())
