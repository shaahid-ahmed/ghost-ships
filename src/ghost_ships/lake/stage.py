"""GS-05: archive-bound, full-day JSONL *staging*, not typed lake publication.

The compressed bytes fed to zstd are the bytes hashed for source identity. A
returned stage means the complete decoder/CSV stream and row count reconciled;
no caller-supplied row iterable or pre-submit file hash can stand in for this.
Failed staging directories remain private and are never promoted to a lake.
"""
from __future__ import annotations

import hashlib
import fcntl
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading

from ghost_ships.ingest.download import file_name
from ghost_ships.lake.bronze import iter_evidence
from ghost_ships.lake.source import verify_input_set


def _consumed_rows(archive: Path, day: str, source_hash: str):
    """Stream one opened archive FD through zstd, hashing the exact input bytes."""
    with archive.open("rb") as source, tempfile.TemporaryFile() as errors:
        before = os.fstat(source.fileno())
        digest = hashlib.sha256()
        feeder_error = []
        process = subprocess.Popen(["zstd", "-q", "-d", "-c", "-M128MB"],
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors)

        def feed():
            try:
                assert process.stdin is not None
                for block in iter(lambda: source.read(1 << 20), b""):
                    digest.update(block)
                    process.stdin.write(block)
            except (OSError, ValueError) as exc:
                feeder_error.append(exc)
            finally:
                if process.stdin is not None:
                    try:
                        process.stdin.close()
                    except OSError:
                        pass

        thread = threading.Thread(target=feed, daemon=True)
        thread.start()
        parse_error = None
        try:
            assert process.stdout is not None
            with io.TextIOWrapper(process.stdout, encoding="utf-8", errors="strict", newline="") as text:
                yield from iter_evidence(text, source_date=day, source_sha256=source_hash)
        except (ValueError, UnicodeError, OSError) as exc:
            parse_error = exc
            process.terminate()
        finally:
            thread.join()
            returncode = process.wait()
        after = os.fstat(source.fileno())
        if parse_error:
            raise ValueError("source CSV/decode failed before staging completed") from parse_error
        if feeder_error or returncode != 0:
            raise ValueError("source decoder or compressed-byte feeder failed")
        if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (
                after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns):
            raise ValueError("source archive changed during staging")
        if digest.hexdigest() != source_hash:
            raise ValueError("consumed source hash differs from verified ingest manifest")


def _existing_stage(path: Path, expected: dict) -> dict:
    """Never overwrite an existing stage; recheck its own byte and metadata evidence."""
    if path.is_symlink() or not path.is_dir():
        raise ValueError("existing stage is not a regular directory")
    rows, manifest = path / "rows.jsonl", path / "manifest.json"
    if rows.is_symlink() or manifest.is_symlink() or not rows.is_file() or not manifest.is_file():
        raise ValueError("existing stage is incomplete or linked")
    try:
        recorded = json.loads(manifest.read_text())
    except (OSError, ValueError) as exc:
        raise ValueError("existing stage manifest is invalid") from exc
    for key, value in expected.items():
        # A stage written before the quarantine policy lacks this identity key.
        # Accept it only if it is clean (zero quarantine), the only thing the old
        # whole-day gate could have staged; a stage that recorded quarantine rows
        # must carry the policy version it was built under.
        if key == "quarantine_policy_version" and key not in recorded:
            if recorded.get("counts", {}).get("quarantine", 0) != 0:
                raise ValueError("existing stage predates the quarantine policy and is not clean")
            continue
        if recorded.get(key) != value:
            raise ValueError("existing stage source identity differs")
    counts = recorded.get("counts")
    if (not isinstance(counts, dict) or set(counts) != {"bronze", "quarantine"} or
            any(type(n) is not int or n < 0 for n in counts.values()) or
            type(recorded.get("row_count")) is not int or
            sum(counts.values()) != recorded["row_count"]):
        raise ValueError("existing stage counts disagree with row count")
    digest = hashlib.sha256()
    count = 0
    with rows.open("rb") as stream:
        for line in stream:
            digest.update(line)
            count += 1
    if count != recorded.get("row_count") or digest.hexdigest() != recorded.get("rows_sha256"):
        raise ValueError("existing stage rows digest or count differs")
    ready = path / ".ready"
    if ready.is_symlink() or not ready.is_file():
        raise ValueError("existing stage is unready; manual recovery required")
    if ready.read_text().strip() != hashlib.sha256(manifest.read_bytes()).hexdigest():
        raise ValueError("existing stage ready marker differs from manifest")
    return {**recorded, "path": str(path)}


def _fsync_dir(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def stage_day(raw_dir: Path, day: str, stage_root: Path, *, max_stage_bytes: int | None = None) -> dict:
    """Stage one fully verified 2024 day as immutable JSONL, never a bronze table.

    The input-set verifier checks the GS-02 manifest and complete archive before
    reading; the decoder then consumes and hashes the *same* bytes it parses.
    Publishing typed bronze/quarantine/silver Parquet and atomic snapshot pointers
    remain separate GS-05 work. Aborted private stages are retained for audit.
    """
    root = Path(raw_dir).resolve()
    # Pin the canonical path before input verification: a swapped alias cannot
    # redirect a later mkdtemp into immutable raw/.
    target = Path(stage_root).resolve()
    if target == root or root in target.parents:
        raise ValueError("staging cannot write into immutable raw source tree")
    with (root / "_manifest.jsonl").open() as source_lock:
        fcntl.flock(source_lock, fcntl.LOCK_SH)
        try:
            return _stage_day_locked(root, day, target, max_stage_bytes)
        finally:
            fcntl.flock(source_lock, fcntl.LOCK_UN)


def _stage_day_locked(root: Path, day: str, target: Path,
                      max_stage_bytes: int | None) -> dict:
    verified = verify_input_set(root, [day])
    source_hash = verified["source_hashes"][day]
    snapshot = verified["source_snapshot"]
    expected = {"status": "validated_stage_not_lake", "source_date": day,
                "source_file": file_name(day), "source_sha256": source_hash,
                "source_snapshot": snapshot, "verified_source_days": verified["source_hashes"],
                "quarantine_policy_version": verified["quarantine_policy_version"],
                "row_count": verified["row_counts"][day]}
    target.mkdir(parents=True, exist_ok=True)
    if target.resolve() != target or target == root or root in target.parents:
        raise ValueError("stage root changed or overlaps immutable raw source")
    dest = target / snapshot / f"date={day}"
    if dest.exists() or dest.is_symlink():
        return _existing_stage(dest, expected)
    if type(max_stage_bytes) is not int or max_stage_bytes < 1:
        raise ValueError("explicit positive stage output budget required")
    if shutil.disk_usage(target).free < max_stage_bytes:
        raise ValueError("stage output budget exceeds available disk space")
    staging = Path(tempfile.mkdtemp(prefix=".staging-", dir=target))
    rows = staging / "rows.jsonl"
    digest = hashlib.sha256()
    counts = {"bronze": 0, "quarantine": 0}
    row_count = 0
    written = 0
    with rows.open("wb") as stream:
        for row in _consumed_rows(root / file_name(day), day, source_hash):
            line = (json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
            if written + len(line) > max_stage_bytes:
                raise ValueError("stage output budget exceeded before day completion")
            stream.write(line)
            digest.update(line)
            written += len(line)
            counts[row["disposition"]] += 1
            row_count += 1
        stream.flush()
        os.fsync(stream.fileno())
    if row_count != verified["row_counts"][day]:
        raise ValueError("staged row count differs from verified ingest manifest")
    # Detect a changed latest ingest record, including a non-cooperating writer.
    if verify_input_set(root, [day]) != verified:
        raise ValueError("source manifest changed during day staging")
    result = {**expected, "row_count": row_count, "counts": counts, "rows_sha256": digest.hexdigest()}
    with (staging / "manifest.json").open("w") as stream:
        json.dump(result, stream, sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    dest.parent.mkdir(parents=True, exist_ok=True)
    # mkdir is exclusive even against another writer's *empty* directory.
    # A crash after mkdir leaves an incomplete, unready stage for inspection.
    os.mkdir(dest)
    os.rename(staging / "rows.jsonl", dest / "rows.jsonl")
    os.rename(staging / "manifest.json", dest / "manifest.json")
    # Recheck after moving files, before making the readiness marker visible.
    if verify_input_set(root, [day]) != verified:
        raise ValueError("source manifest changed before stage readiness")
    marker = staging / ".ready"
    with marker.open("x") as stream:
        stream.write(hashlib.sha256((dest / "manifest.json").read_bytes()).hexdigest() + "\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.link(marker, dest / ".ready")  # no-clobber atomic readiness marker
    _fsync_dir(dest)
    _fsync_dir(dest.parent)
    return {**result, "path": str(dest)}
