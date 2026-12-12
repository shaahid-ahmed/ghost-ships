"""Fail-closed, read-only handoff for a *planned* one-day Spark/HDFS run.

There is no HDFS client, quota approval, distributed output read-back, or atomic
publication here. A plan is not a ready partition. Only a separate cluster-side
writer/verifier may use these target URIs, and must refuse existing partitions.
"""
from __future__ import annotations

import hashlib
from pathlib import Path
from urllib.parse import urlsplit

from ghost_ships.ingest.download import file_name
from ghost_ships.lake.parquet_day import _schema, verify_typed_day
from ghost_ships.lake.source import verify_input_set


def _hdfs_root(uri: str) -> str:
    """Accept a single absolute HDFS namespace, not aliases or traversal."""
    if not isinstance(uri, str) or any(ord(c) < 33 or ord(c) == 127 for c in uri) or "%" in uri:
        raise ValueError("an unescaped absolute HDFS root URI is required")
    parts = urlsplit(uri)
    try:
        port = parts.port
        hostname = parts.hostname
    except ValueError as exc:
        raise ValueError("valid HDFS host and port required") from exc
    if (parts.scheme != "hdfs" or not hostname or port == 0 or "@" in parts.netloc or
            parts.query or parts.fragment or not parts.path.startswith("/") or
            "//" in parts.path or any(piece in {".", ".."} for piece in parts.path.split("/"))):
        raise ValueError("an absolute HDFS root without traversal, query or userinfo is required")
    return uri.rstrip("/")


def plan_distributed_day(raw_dir: Path, day: str, source_stage_root: Path,
                         typed_root: Path, hdfs_staging_root_uri: str, *,
                         batch_rows: int, max_source_rows: int) -> dict:
    """Audit local raw→JSONL→typed rows and describe unverified HDFS targets.

    Bounded by an explicit one-day source-row ceiling and the local parity batch
    size. No Spark session, HDFS access, file write, ready marker or publication.
    The returned JSON-serializable manifest is planning evidence only; downstream
    must independently prove bytes, rows and schema on HDFS before any readiness.
    """
    if type(max_source_rows) is not int or not 1 <= max_source_rows <= 100_000_000:
        raise ValueError("max_source_rows must be a bounded positive integer")
    if type(batch_rows) is not int or not 1 <= batch_rows <= 100_000:
        raise ValueError("batch_rows must be a bounded positive integer")
    file_name(day)
    hdfs_root = _hdfs_root(hdfs_staging_root_uri)
    raw, stage, typed = (Path(p).resolve() for p in (raw_dir, source_stage_root, typed_root))
    if (typed == raw or raw in typed.parents or typed == stage or stage in typed.parents):
        raise ValueError("typed input cannot overlap immutable raw or source stage")
    source_manifest_path = raw / "_manifest.jsonl"
    source_manifest_digest = hashlib.sha256(source_manifest_path.read_bytes()).hexdigest()
    first = verify_input_set(raw, [day])
    if first["row_counts"][day] > max_source_rows:
        raise ValueError("source day exceeds explicit distributed planning row ceiling")
    partition_name = first["source_snapshot"] + f"/date={day}"
    source_stage_manifest = stage / partition_name / "manifest.json"
    typed_manifest = typed / partition_name / "manifest.json"
    stage_digest = hashlib.sha256(source_stage_manifest.read_bytes()).hexdigest()
    typed_digest = hashlib.sha256(typed_manifest.read_bytes()).hexdigest()
    result = verify_typed_day(raw, day, stage, typed, batch_rows=batch_rows)
    if (hashlib.sha256(source_stage_manifest.read_bytes()).hexdigest() != stage_digest or
            hashlib.sha256(typed_manifest.read_bytes()).hexdigest() != typed_digest):
        raise ValueError("local stage or typed manifest changed during planning audit")
    last = verify_input_set(raw, [day])
    if first != last or result["source_snapshot"] != last["source_snapshot"] or \
            result["source_sha256"] != last["source_hashes"][day] or \
            result["row_count"] != last["row_counts"][day]:
        raise ValueError("source identity changed during distributed planning audit")
    # Recheck after parity; this is not an atomic snapshot or remote attestation.
    if (hashlib.sha256(source_manifest_path.read_bytes()).hexdigest() != source_manifest_digest or
            verify_input_set(raw, [day]) != last or
            hashlib.sha256(source_manifest_path.read_bytes()).hexdigest() != source_manifest_digest):
        raise ValueError("source manifest changed during planning")
    partition = f"{hdfs_root}/{result['source_snapshot']}/date={day}"
    import pyarrow as pa  # verify_typed_day already required and checked this profile
    schema = _schema(pa)
    if hashlib.sha256(str(schema).encode()).hexdigest() != result["schema_sha256"]:
        raise ValueError("typed schema changed during planning")
    return {
        "status": "planned_only_unverified_hdfs", "ready": False,
        "remote_verified": False, "publication_allowed": False,
        "target_write_mode": "error_if_exists",
        "source_date": day, "source_file": result["source_file"],
        "source_sha256": result["source_sha256"],
        "source_snapshot": result["source_snapshot"],
        "source_manifest_sha256": source_manifest_digest,
        "source_stage_manifest_sha256": stage_digest,
        "typed_manifest_sha256": typed_digest,
        "source_stage_rows_sha256": result["source_stage_rows_sha256"],
        "row_count": result["row_count"], "counts": result["counts"],
        "receipt_count": result["receipt_count"],
        "valid_position_count": result["valid_position_count"],
        "quarantine_by_reason": result["quarantine_by_reason"],
        "typed_schema_sha256": result["schema_sha256"],
        "typed_schema": [{"name": field.name, "type": str(field.type), "nullable": field.nullable}
                         for field in schema],
        "typed_files": result["files"],
        "targets": {branch: f"{partition}/{branch}" for branch in ("bronze", "quarantine")},
    }
