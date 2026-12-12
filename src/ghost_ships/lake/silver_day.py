"""Private local one-day typed bronze → silver Parquet, not lake publication.

The source-bound typed parity audit is mandatory. Spark projection groups the
complete bounded bronze day; a ready marker is installed only after both
branches have been read back and reconciled. No HDFS/annual or hard memory bound
is claimed. Failed private staging/output directories require manual recovery.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile

from ghost_ships.lake.parquet_day import verify_typed_day
from ghost_ships.lake.silver_spark import project_silver_day
from ghost_ships.lake.stage import _fsync_dir

_BRANCHES = ("heard_at", "positions")
_BASE = (("date", "string"), ("source_date", "string"),
         ("source_file", "string"), ("source_sha256", "string"),
         ("source_row_key", "string"), ("source_snapshot", "string"),
         ("schema_version", "string"), ("mmsi", "string"),
         ("event_time_utc", "timestamp"), ("longitude", "double"),
         ("latitude", "double"))
_END = (("qc_flags", "array<string>"), ("same_time_conflict", "boolean"),
        ("duplicate_multiplicity", "bigint"))
_SCHEMA = {"heard_at": _BASE + (("has_valid_position", "boolean"),) + _END,
           "positions": _BASE + (("sog_knots", "double"),) + _END}


def _files(root: Path) -> tuple[dict[str, str], int]:
    """Hash every output file, including Spark metadata; reject linked entries."""
    files = {}
    size = 0
    for entry in sorted(root.rglob("*")):
        if entry.is_symlink() or not (entry.is_file() or entry.is_dir()):
            raise ValueError("silver output contains a linked or unsupported entry")
        if entry.is_file():
            with entry.open("rb") as stream:
                files[entry.relative_to(root).as_posix()] = hashlib.file_digest(stream, "sha256").hexdigest()
            size += entry.stat().st_size
    return files, size


def _readback(spark, root: Path, expected_counts: dict, schemas: dict | None = None) -> dict:
    found = {}
    for branch in _BRANCHES:
        directory = root / branch
        if directory.is_symlink() or not directory.is_dir():
            raise ValueError("silver branch is missing or linked")
        frame = spark.read.parquet(str(directory))
        if tuple((field.name, field.dataType.simpleString()) for field in frame.schema) != _SCHEMA[branch]:
            raise ValueError("silver branch read-back schema differs from frozen projection")
        found[branch] = frame.schema.jsonValue()
        if frame.count() != expected_counts[branch]:
            raise ValueError("silver branch read-back row count differs")
        if schemas is not None and found[branch] != schemas[branch]:
            raise ValueError("silver branch read-back schema differs")
    return found


def _existing(spark, path: Path, expected: dict) -> dict:
    if path.is_symlink() or not path.is_dir():
        raise ValueError("existing silver day is not a regular directory")
    manifest, ready = path / "manifest.json", path / ".ready"
    if (manifest.is_symlink() or ready.is_symlink() or not manifest.is_file() or
            not ready.is_file()):
        raise ValueError("existing silver day is unready; manual recovery required")
    if ready.read_text().strip() != hashlib.sha256(manifest.read_bytes()).hexdigest():
        raise ValueError("existing silver ready marker differs from manifest")
    try:
        recorded = json.loads(manifest.read_text())
    except (ValueError, OSError) as exc:
        raise ValueError("existing silver manifest is invalid") from exc
    if any(recorded.get(k) != v for k, v in expected.items()):
        raise ValueError("existing silver source identity differs")
    counts = recorded.get("counts")
    if (not isinstance(counts, dict) or set(counts) != set(_BRANCHES) or
            type(counts["heard_at"]) is not int or counts["heard_at"] != expected["receipt_count"] or
            type(counts["positions"]) is not int or counts["positions"] != expected["valid_position_count"]):
        raise ValueError("existing silver counts disagree with typed source")
    schemas = recorded.get("schemas")
    if not isinstance(schemas, dict) or set(schemas) != set(_BRANCHES):
        raise ValueError("existing silver schemas are incomplete")
    files = recorded.get("files")
    if not isinstance(files, dict) or not files:
        raise ValueError("existing silver file inventory is incomplete")
    current, size = _files(path)
    # The manifest and marker are not part of the branch inventory.
    current.pop("manifest.json", None)
    current.pop(".ready", None)
    size -= manifest.stat().st_size + ready.stat().st_size
    if current != files or size != recorded.get("parquet_bytes"):
        raise ValueError("existing silver file checksum or byte count differs")
    _readback(spark, path, counts, schemas)
    return {**recorded, "path": str(path)}


def write_silver_day(*, spark, raw_dir: Path, day: str, source_stage_root: Path,
                     typed_root: Path, output_root: Path, source_sha256: str,
                     source_snapshot: str, max_records: int, max_input_bytes: int,
                     max_output_bytes: int, verify_batch_rows: int) -> dict:
    """Persist one archive-attested typed day as local heard_at and positions.

    All budgets and source identifiers are explicit. No output is published if
    input parity, Spark projection, branch read-back or source recheck fails.
    Existing destinations are never replaced; unready ones need manual recovery.
    """
    for name, value in (("max_records", max_records), ("max_input_bytes", max_input_bytes),
                        ("max_output_bytes", max_output_bytes), ("verify_batch_rows", verify_batch_rows)):
        if type(value) is not int or value < 1:
            raise ValueError(f"{name} must be a positive integer")
    if verify_batch_rows > 100_000:
        raise ValueError("verify_batch_rows exceeds local parity range")
    roots = [Path(p).resolve() for p in (raw_dir, source_stage_root, typed_root, output_root)]
    raw, stage_root, typed, out = roots
    if (any(out == p or p in out.parents or out in p.parents for p in roots[:3]) or
            len(set(roots[:3])) != 3):
        raise ValueError("silver output must be separate from raw, source stage and typed trees")
    if Path(output_root).is_symlink():
        raise ValueError("silver output root cannot be linked")
    # This is a full row-value comparison against a freshly decoded raw archive,
    # not just a self-consistent typed manifest/hash check.
    source = verify_typed_day(raw, day, stage_root, typed, batch_rows=verify_batch_rows)
    if source["source_sha256"] != source_sha256 or source["source_snapshot"] != source_snapshot:
        raise ValueError("declared silver source identity differs from verified typed day")
    if source["receipt_count"] > max_records:
        raise ValueError("typed source day exceeds max_records")
    typed_path = Path(source["path"])
    input_files, input_bytes = _files(typed_path)
    if input_bytes > max_input_bytes:
        raise ValueError("typed input byte budget exceeded")
    expected = {"status": "local_silver_day_not_published", "source_date": day,
                "source_file": source["source_file"], "source_sha256": source_sha256,
                "source_snapshot": source_snapshot,
                "source_typed_files": source["files"],
                "source_stage_rows_sha256": source["source_stage_rows_sha256"],
                "receipt_count": source["receipt_count"],
                "valid_position_count": source["valid_position_count"]}
    out.mkdir(parents=True, exist_ok=True, mode=0o700)
    if out.resolve() != out or Path(output_root).is_symlink() or any(
            out == p or p in out.parents or out in p.parents for p in roots[:3]):
        raise ValueError("silver output root changed or overlaps source")
    parent = out / source_snapshot
    if (parent.is_symlink() or (parent.exists() and
            (parent.resolve() != parent or any(
                parent.resolve() == p or p in parent.resolve().parents
                for p in roots[:3])))):
        raise ValueError("silver snapshot parent is linked or overlaps source")
    dest = parent / f"date={day}"
    if dest.exists() or dest.is_symlink():
        return _existing(spark, dest, expected)
    if shutil.disk_usage(out).free < max_output_bytes:
        raise ValueError("silver output budget exceeds free disk space")
    staging = Path(tempfile.mkdtemp(prefix=".staging-", dir=out))
    bronze = spark.read.parquet(str(typed_path / "bronze.parquet"))
    views = project_silver_day(bronze, source_date=day, source_sha256=source_sha256,
                               source_snapshot=source_snapshot, max_records=max_records)
    counts = {"heard_at": source["receipt_count"],
              "positions": source["valid_position_count"]}
    for branch in _BRANCHES:
        views[branch].write.mode("errorifexists").parquet(str(staging / branch))
    schemas = _readback(spark, staging, counts)
    files, size = _files(staging)
    if size > max_output_bytes:
        raise ValueError("silver output byte budget exceeded")
    if not files or not any(name.startswith("heard_at/") for name in files) or not any(
            name.startswith("positions/") for name in files):
        raise ValueError("silver branch file inventory is incomplete")
    result = {**expected, "counts": counts, "schemas": schemas, "files": files,
              "parquet_bytes": size, "typed_input_bytes": input_bytes}
    manifest = staging / "manifest.json"
    with manifest.open("x") as stream:
        json.dump(result, stream, sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    dest.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.mkdir(dest, mode=0o700)  # exclusive, even against an empty concurrent day
    for branch in _BRANCHES:
        os.rename(staging / branch, dest / branch)
    os.rename(manifest, dest / "manifest.json")
    # A changed source is not allowed to acquire a silver-ready marker.
    again = verify_typed_day(raw, day, stage_root, typed, batch_rows=verify_batch_rows)
    if again != source or _files(typed_path) != (input_files, input_bytes):
        raise ValueError("typed or raw source changed before silver readiness")
    _readback(spark, dest, counts, schemas)
    moved, moved_bytes = _files(dest)
    moved.pop("manifest.json", None)
    if moved != files or moved_bytes - (dest / "manifest.json").stat().st_size != size:
        raise ValueError("silver branch changed before readiness")
    # Make the branches and manifest durable *before* any ready marker exists, so
    # a sync failure here can never leave a false ready on an unsynced directory.
    _fsync_dir(dest)
    _fsync_dir(dest.parent)
    marker = staging / ".ready"
    with marker.open("x") as stream:
        stream.write(hashlib.sha256((dest / "manifest.json").read_bytes()).hexdigest() + "\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.link(marker, dest / ".ready")
    _fsync_dir(dest)
    marker.unlink()
    staging.rmdir()
    return {**result, "path": str(dest)}
