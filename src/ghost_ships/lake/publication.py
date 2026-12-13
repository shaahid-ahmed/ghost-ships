"""Local POSIX-only JSONL snapshot publication; not HDFS atomicity.

Input contract: prepared/manifest.json and .ready (SHA-256 of manifest bytes),
plus bronze, quarantine, heard_at, positions directories, each with a manifest.json
and rows.jsonl. Table manifests bind source, schema version/column names, row count
and file digest. Caller supplies independent expected counts, schemas and source ID.
A selected.json pointer names an immutable generation; it is never an evidence file.
No cleanup or implicit repair of incomplete generations is performed.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile

TABLES = ("bronze", "quarantine", "heard_at", "positions")
_SHA = re.compile(r"[0-9a-f]{64}\Z")
_GENERATION = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")


def _checkpoint(name: str) -> None:
    """Test seam: a raised exception represents an interrupted publication."""


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _regular(path: Path) -> None:
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"missing or linked regular file: {path}")


def _directory(path: Path) -> None:
    if path.is_symlink() or not path.is_dir():
        raise ValueError(f"missing or linked directory: {path}")


def _json_file(path: Path) -> tuple[dict, bytes]:
    _regular(path)
    raw = path.read_bytes()
    try:
        obj = json.loads(raw)
    except (ValueError, UnicodeError) as exc:
        raise ValueError(f"invalid JSON manifest: {path}") from exc
    if not isinstance(obj, dict):
        raise ValueError("manifest must be a JSON object")
    return obj, raw


def _validate(path: Path, source_snapshot: str, counts: dict, version: str,
              schemas: dict, *, require_ready: bool = True) -> str:
    _directory(path)
    if not isinstance(source_snapshot, str) or not _SHA.fullmatch(source_snapshot):
        raise ValueError("source_snapshot must be a SHA-256 hex digest")
    if (not isinstance(version, str) or not version or not isinstance(counts, dict) or
            set(counts) != set(TABLES) or
            any(type(n) is not int or n < 0 for n in counts.values()) or
            not isinstance(schemas, dict) or set(schemas) != set(TABLES)):
        raise ValueError("expected counts/schema contract incomplete")
    if counts["bronze"] != counts["heard_at"] or counts["positions"] > counts["heard_at"]:
        raise ValueError("receipt and position counts disagree")
    top, top_bytes = _json_file(path / "manifest.json")
    top_sha = _digest(top_bytes)
    if require_ready:
        _regular(path / ".ready")
        if (path / ".ready").read_bytes() != (top_sha + "\n").encode("ascii"):
            raise ValueError("missing or mismatched readiness marker")
    if (set(top) != {"source_snapshot", "schema_version", "counts", "tables"} or
            top["source_snapshot"] != source_snapshot or top["schema_version"] != version or
            not isinstance(top["counts"], dict) or
            any(type(top["counts"].get(k)) is not int for k in TABLES) or
            top["counts"] != counts or not isinstance(top["tables"], dict) or
            set(top["tables"]) != set(TABLES)):
        raise ValueError("snapshot manifest differs from expected source/counts/schema")
    if set(path.iterdir()) != {path / "manifest.json", path / ".ready", *(path / n for n in TABLES)}:
        raise ValueError("unexpected snapshot entries")
    for table in TABLES:
        directory = path / table
        _directory(directory)
        if set(directory.iterdir()) != {directory / "manifest.json", directory / "rows.jsonl"}:
            raise ValueError("unexpected table entries")
        manifest, manifest_bytes = _json_file(directory / "manifest.json")
        columns = schemas[table]
        files = manifest.get("files")
        if (not isinstance(columns, (list, tuple)) or not columns or
                any(not isinstance(c, str) or not c for c in columns) or
                len(set(columns)) != len(columns) or
                "source_snapshot" not in columns or "schema_version" not in columns or
                type(manifest.get("row_count")) is not int or
                not isinstance(files, dict) or set(files) != {"rows.jsonl"} or
                not isinstance(files["rows.jsonl"], str) or
                not _SHA.fullmatch(files["rows.jsonl"]) or
                manifest != {"table": table, "source_snapshot": source_snapshot,
                             "schema_version": version, "row_count": counts[table],
                             "columns": list(columns), "files": files} or
                top["tables"][table] != _digest(manifest_bytes)):
            raise ValueError(f"{table} table manifest/schema/source differs")
        _regular(directory / "rows.jsonl")
        file_sha = hashlib.sha256()
        actual = 0
        with (directory / "rows.jsonl").open("rb") as stream:
            for line in stream:
                file_sha.update(line)
                if not line.endswith(b"\n"):
                    raise ValueError("truncated JSONL row")
                try:
                    row = json.loads(line)
                except (ValueError, UnicodeError) as exc:
                    raise ValueError("invalid JSONL row") from exc
                if (not isinstance(row, dict) or set(row) != set(columns) or
                        row["source_snapshot"] != source_snapshot or row["schema_version"] != version):
                    raise ValueError("JSONL row schema/source differs")
                actual += 1
        if actual != counts[table] or file_sha.hexdigest() != manifest["files"]["rows.jsonl"]:
            raise ValueError(f"{table} row count or file hash differs")
    return top_sha


def _selected(root: Path) -> dict | None:
    pointer = root / "selected.json"
    if not pointer.exists() and not pointer.is_symlink():
        return None
    item, _ = _json_file(pointer)
    generation = item.get("generation")
    if not isinstance(generation, str) or not _GENERATION.fullmatch(generation):
        raise ValueError("selected generation identifier invalid")
    if set(item) != {"generation", "manifest_sha256", "source_snapshot", "counts",
                     "schema_version", "schemas"}:
        raise ValueError("selected pointer contract invalid")
    generation_path = root / "generations" / generation
    verified = _validate(generation_path, item["source_snapshot"], item["counts"],
                         item["schema_version"], item["schemas"])
    if verified != item["manifest_sha256"]:
        raise ValueError("selected generation digest differs")
    return item


def read_selected(root: Path) -> dict | None:
    """Read selected generation and verify every underlying file; None if never selected."""
    root = Path(root)
    if root.is_symlink():
        raise ValueError("linked publication root")
    if not root.exists():
        return None
    _directory(root)
    return _selected(root)


def publish_snapshot(prepared: Path, root: Path, generation: str, *,
                     source_snapshot: str, expected_counts: dict,
                     expected_schema_version: str, expected_schemas: dict) -> dict:
    """Verify, durably create a no-clobber generation, then atomically select it.

    Requires one local POSIX filesystem for root/generations and selected.json,
    fsync-capable directories, and cooperating writers using this function. An
    incomplete generation remains untouched for inspection; rerun fails closed.
    If interrupted around pointer replacement, readers see either the old or
    new *complete* generation; the new choice is durable only after root fsync.
    The prepared directory is copied, never moved or deleted. No HDFS guarantees.
    """
    if not isinstance(generation, str) or not _GENERATION.fullmatch(generation):
        raise ValueError("invalid generation identifier")
    prepared, root = Path(prepared), Path(root)
    if prepared.is_symlink() or root.is_symlink():
        raise ValueError("linked prepared or publication root")
    prepared, root = prepared.resolve(), root.resolve()
    if prepared == root or prepared in root.parents or root in prepared.parents:
        raise ValueError("prepared and publication trees must be separate")
    counts = dict(expected_counts)
    schemas = {name: list(columns) for name, columns in expected_schemas.items()}
    verified = _validate(prepared, source_snapshot, counts, expected_schema_version, schemas)
    root.mkdir(parents=True, exist_ok=True)
    _directory(root)
    lock = root / ".publication.lock"
    if lock.is_symlink():
        raise ValueError("publication lock is linked")
    with lock.open("a+b") as lock_stream:
        fcntl.flock(lock_stream, fcntl.LOCK_EX)
        try:
            old = _selected(root)
            dest_root = root / "generations"
            dest_root.mkdir(exist_ok=True)
            _directory(dest_root)
            dest = dest_root / generation
            _checkpoint("before_generation")
            if dest.exists() or dest.is_symlink():
                if _validate(dest, source_snapshot, counts, expected_schema_version, schemas) != verified:
                    raise ValueError("generation ID conflicts with existing data")
            else:
                os.mkdir(dest, mode=0o700)  # exclusive even against empty directory
                _fsync_dir(dest_root)
                _checkpoint("after_generation_mkdir")
                for table in TABLES:
                    directory = dest / table
                    os.mkdir(directory, mode=0o700)
                    for filename in ("rows.jsonl", "manifest.json"):
                        _copy_file(prepared / table / filename, directory / filename)
                    _fsync_dir(directory)
                _copy_file(prepared / "manifest.json", dest / "manifest.json")
                # Detect mutations during the copy; preserve incomplete destination on failure.
                if _validate(prepared, source_snapshot, counts, expected_schema_version, schemas) != verified:
                    raise ValueError("prepared snapshot changed during copy")
                _copy_file(prepared / ".ready", dest / ".ready")
                _validate(dest, source_snapshot, counts, expected_schema_version, schemas)
                _fsync_dir(dest)
                _fsync_dir(dest_root)
                _checkpoint("after_generation_ready")
            item = {"generation": generation, "manifest_sha256": verified,
                    "source_snapshot": source_snapshot, "counts": counts,
                    "schema_version": expected_schema_version, "schemas": schemas}
            if old == item:
                return item
            _checkpoint("before_pointer")
            # Unique temp leaves any interrupted predecessor intact for inspection.
            fd, name = tempfile.mkstemp(prefix=".selected.pending-", dir=root)
            temporary = Path(name)
            with os.fdopen(fd, "wb") as stream:
                stream.write((json.dumps(item, sort_keys=True, separators=(",", ":")) + "\n").encode())
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, root / "selected.json")
            _checkpoint("after_pointer_replace")
            _fsync_dir(root)
            _checkpoint("after_pointer_fsync")
            return item
        finally:
            fcntl.flock(lock_stream, fcntl.LOCK_UN)


def _copy_file(source: Path, target: Path) -> None:
    _regular(source)
    with source.open("rb") as reader, target.open("xb") as writer:
        for block in iter(lambda: reader.read(1 << 20), b""):
            writer.write(block)
        writer.flush()
        os.fsync(writer.fileno())
