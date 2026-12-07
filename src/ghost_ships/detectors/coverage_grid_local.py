"""Run the coverage-grid Hadoop Streaming scripts locally, the way Hadoop would.

Not a Hadoop replacement: it exercises the exact job scripts with Hadoop's contract (input
split into several map tasks per file, the mapper told its file name, map output combined,
partitioned across several reducers by key hash, sorted by KEY ONLY within each partition, so
values with equal keys arrive in no particular order), so the scripts are tested before they
reach the cluster. Like Hadoop Streaming, it re-splits combiner output into key and value with
the reduce-output key setting (stream.num.reduce.output.key.fields, default 1): leaving that
at 1 made YARN group job 1 by cell_lat alone, and this runner reproduces that failure. Sorting uses `LC_ALL=C sort` on temp files,
so a full source day fits in bounded memory.
"""
from __future__ import annotations

import os
import pathlib
import subprocess
import sys
import tempfile
import zlib

from ghost_ships.detectors import coverage_grid as g

JOBS = pathlib.Path(__file__).resolve().parents[3] / "jobs" / "coverage_grid"


def _run(script, args, stdin_path, stdout_path, env=None):
    with open(stdin_path, "rb") as fin, open(stdout_path, "wb") as fout:
        proc = subprocess.run([sys.executable, str(JOBS / script), *args], stdin=fin, stdout=fout,
                              stderr=subprocess.PIPE, env={**os.environ, **(env or {})})
    if proc.returncode != 0:
        raise RuntimeError(f"{script} failed: {proc.stderr.decode(errors='replace')[-2000:]}")
    counters = {}
    for line in proc.stderr.decode(errors="replace").splitlines():
        if line.startswith("reporter:counter:"):
            group, name, n = line[len("reporter:counter:"):].split(",")
            counters[name] = counters.get(name, 0) + int(n)
    return counters


# Field counts the cluster script sets for each job (map key fields, reduce/combiner key fields).
JOB1_KEY_FIELDS = (4, 4)
JOB2_KEY_FIELDS = (3, 3)


def _sort(path, key_fields):
    """Byte order on the first key_fields fields only; stable, so values keep arrival order."""
    subprocess.run(["sort", "-s", "-t", "\t", f"-k1,{key_fields}", "-o", str(path), str(path)],
                   check=True, env={**os.environ, "LC_ALL": "C"})


def _key(line, fields):
    return "\t".join(line.rstrip("\n").split("\t")[:fields])


def _job(tmp, name, map_inputs, mapper, margs, reducer, key_fields, reducers, combine, combiner_args=()):
    """map_inputs: list of (split_path, env). key_fields = (map, reduce-output) key field counts.

    Returns reducer output paths and summed counters (combiner counters are not added).
    """
    map_keys, reduce_keys = key_fields
    counters: dict = {}
    parts = [tmp / f"{name}-part-{r}" for r in range(reducers)]
    handles = [open(p, "w") for p in parts]
    try:
        for i, (split, env) in enumerate(map_inputs):
            mout = tmp / f"{name}-map-{i}"
            for k, v in _run(mapper, margs, split, mout, env).items():
                counters[k] = counters.get(k, 0) + v
            fields = map_keys
            if combine:
                _sort(mout, map_keys)
                cout = tmp / f"{name}-comb-{i}"
                _run(reducer, list(combiner_args), mout, cout)
                mout, fields = cout, reduce_keys  # Streaming re-splits combiner output this way
            with open(mout) as fh:
                for line in fh:
                    handles[zlib.crc32(_key(line, fields).encode()) % reducers].write(f"{line.rstrip(chr(10))}\n")
    finally:
        for h in handles:
            h.close()
    outs = []
    for r, part in enumerate(parts):
        _sort(part, reduce_keys if combine else map_keys)
        rout = tmp / f"{name}-out-{r}"
        for k, v in _run(reducer, [], part, rout).items():
            counters[f"reduce_{k}"] = counters.get(f"reduce_{k}", 0) + v
        outs.append(rout)
    return outs, counters


def _plain(src: pathlib.Path, tmp: pathlib.Path) -> pathlib.Path:
    """Plain CSV path for a source; .csv.zst is decoded to a temp file of the same day name."""
    if src.name.endswith(".zst"):
        out = tmp / src.name[:-4]
        with open(out, "wb") as fh:
            subprocess.run(["zstd", "-q", "-d", "-c", "--", str(src)], stdout=fh, check=True)
        return out
    return src


def _split(src: pathlib.Path, tmp: pathlib.Path, splits: int):
    """Contiguous line ranges, like input splits; streamed so a full day fits in memory."""
    with open(src, "rb") as fh:
        total = sum(1 for _ in fh)
    size = max(-(-total // splits), 1)
    paths, out, n = [], None, 0
    with open(src, "rb") as fh:
        for line in fh:
            if out is None or n == size:
                if out:
                    out.close()
                paths.append(tmp / f"in-{src.name}-{len(paths)}")
                out, n = open(paths[-1], "wb"), 0
            out.write(line)
            n += 1
    if out:
        out.close()
    return paths or [_empty(tmp, src.name)]


def _empty(tmp, name):
    p = tmp / f"in-{name}-empty"
    p.write_bytes(b"")
    return p


def run(source_files, cell_deg, bin_minutes, *, splits=3, reducers=2, combine=True, workdir=None,
        key_fields=(JOB1_KEY_FIELDS, JOB2_KEY_FIELDS), require_framing=True):
    """source_files: NOAA daily files named ais-YYYY-MM-DD.csv or .csv.zst.

    Precondition, enforced here: every CSV record is on one physical line. Hadoop's line reader
    (and this runner, like it) would split a quoted multi-line record into broken lines, so a
    day with any such record raises ValueError before a map task runs. require_framing=False is
    only for tests that demonstrate the failure the guard prevents.

    Returns ({(cell_lat, cell_lon, bin): vessels}, counters); counters include line_framing.
    """
    with tempfile.TemporaryDirectory(dir=workdir) as d:
        tmp = pathlib.Path(d)
        margs = ["--cell-deg", str(cell_deg), "--bin-minutes", str(bin_minutes)]
        inputs, framing = [], {}
        for src in map(pathlib.Path, source_files):
            plain = _plain(src, tmp)
            if require_framing:
                with open(plain, encoding="utf-8", errors="strict", newline="") as fh:
                    framing[plain.name] = g.require_line_framed(fh, plain.name)
            env = {"mapreduce_map_input_file": f"hdfs://local/raw/{plain.name}"}
            inputs += [(p, env) for p in _split(plain, tmp, splits)]
        job1, c1 = _job(tmp, "dedup", inputs, "dedup_mapper.py", margs, "dedup_reducer.py",
                        key_fields[0], reducers, combine, ["--combiner"])
        job2, c2 = _job(tmp, "count", [(p, {}) for p in job1], "count_mapper.py", [],
                        "count_reducer.py", key_fields[1], reducers, combine)
        grid = {}
        for out in job2:
            with open(out) as fh:
                for line in fh:
                    a, b, c, n = line.rstrip("\n").split("\t")
                    key = (int(a), int(b), int(c))
                    if key in grid:
                        raise RuntimeError(f"cell/bin {key} emitted by two reducers")
                    grid[key] = int(n)
    return grid, {**c1, **{f"job2_{k}": v for k, v in c2.items()}, "line_framing": framing}
