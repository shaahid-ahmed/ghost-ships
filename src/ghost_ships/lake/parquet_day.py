"""GS-05 optional local typed-bronze/quarantine Parquet pilot, NOT a published lake.

Consumes only a fully verified source-bound JSONL stage (lake.stage). Physical
rows, frozen raw strings, source keys and QC dispositions survive conversion.
The two Parquet branches are private, one-day output; no silver/global grouping
or atomic lake pointer is implied by this local readiness marker.
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile

from ghost_ships.ingest.download import file_name
from ghost_ships.ingest.validation import HEADER, INTEGER, NUMERIC, classify
from ghost_ships.lake.bronze import adapt_row, stable_row_key
from ghost_ships.lake.stage import stage_day, _consumed_rows, _existing_stage, _fsync_dir
from ghost_ships.lake.source import verify_input_set


def _schema(pa):
    return pa.schema([
        pa.field("source_date", pa.string(), nullable=False),
        pa.field("source_file", pa.string(), nullable=False),
        pa.field("source_sha256", pa.string(), nullable=False),
        pa.field("source_snapshot", pa.string(), nullable=False),
        pa.field("source_row_key", pa.string(), nullable=False),
        pa.field("source_ordinal", pa.int64(), nullable=False),
        pa.field("schema_version", pa.string(), nullable=False),
        pa.field("disposition", pa.string(), nullable=False),
        pa.field("reason", pa.string()),
        pa.field("mmsi", pa.string()),
        pa.field("event_time_utc", pa.timestamp("us", tz="UTC")),
        pa.field("has_valid_position", pa.bool_(), nullable=False),
        pa.field("qc_flags", pa.list_(pa.field("element", pa.string())), nullable=False),
        pa.field("raw_fields", pa.list_(pa.field("element", pa.string()))),
        *[pa.field("raw_" + name, pa.string()) for name in HEADER],
        *[pa.field("parsed_" + name, pa.int64() if name in INTEGER else pa.float64())
          for name in HEADER if name in NUMERIC],
    ])


def _typed_row(row: dict, stage: dict, ordinal: int) -> dict:
    """Keep original strings and derive nullable typed values only when valid."""
    if (row.get("source_ordinal") != ordinal or row.get("source_date") != stage["source_date"] or
            row.get("source_sha256") != stage["source_sha256"] or
            row.get("source_row_key") != stable_row_key(stage["source_sha256"], ordinal) or
            row.get("disposition") not in {"bronze", "quarantine"}):
        raise ValueError("staged row source identity, order or disposition differs")
    raw = row.get("raw")
    if raw is not None and (not isinstance(raw, dict) or set(raw) != set(HEADER)):
        raise ValueError("staged raw fields do not match frozen 2024 header")
    if raw is None and not isinstance(row.get("raw_fields"), list):
        raise ValueError("staged quarantined row has no raw evidence")
    fields_raw = [raw[k] for k in HEADER] if raw is not None else row["raw_fields"]
    derived = adapt_row(fields_raw, source_date=stage["source_date"],
                        source_sha256=stage["source_sha256"], ordinal=ordinal)
    for key in ("disposition", "reason", "heard_at", "qc_flags", "schema_version", "raw", "raw_fields"):
        if row.get(key) != derived.get(key):
            raise ValueError("staged row derived field disagrees with frozen raw source")
    if ((list(row["position"]) if row.get("position") is not None else None) !=
            (list(derived["position"]) if derived["position"] is not None else None)):
        raise ValueError("staged row derived position disagrees with frozen raw source")
    stamp = datetime.fromisoformat(row["heard_at"].replace("Z", "+00:00")) if row.get("heard_at") else None
    fields = {"source_date": stage["source_date"], "source_file": stage["source_file"],
              "source_sha256": stage["source_sha256"], "source_snapshot": stage["source_snapshot"],
              "source_row_key": row["source_row_key"], "source_ordinal": ordinal,
              "schema_version": row["schema_version"], "disposition": row["disposition"],
              "reason": row.get("reason"), "mmsi": raw["mmsi"] if stamp else None,
              "event_time_utc": stamp, "has_valid_position": row.get("position") is not None,
              "qc_flags": list(row.get("qc_flags") or []), "raw_fields": row.get("raw_fields")}
    for name in HEADER:
        fields["raw_" + name] = raw[name] if raw else None
    for name in HEADER:
        if name in NUMERIC:
            value = raw[name] if raw else None
            if value is not None and classify(name, value) == "valid":
                number = int(value) if name in INTEGER else float(value)
                if name in INTEGER and not -(1 << 63) <= number < (1 << 63):
                    raise ValueError("typed numeric value exceeds int64; day not ready")
                fields["parsed_" + name] = number
            else:
                fields["parsed_" + name] = None
    return fields


def _checked_output(path: Path, expected: dict, schema, pq) -> dict:
    if path.is_symlink() or not path.is_dir():
        raise ValueError("existing typed stage is not a regular directory")
    manifest, ready = path / "manifest.json", path / ".ready"
    if (manifest.is_symlink() or ready.is_symlink() or not manifest.is_file() or
            not ready.is_file()):
        raise ValueError("existing typed stage is unready or incomplete; manual recovery")
    if ready.read_text().strip() != hashlib.sha256(manifest.read_bytes()).hexdigest():
        raise ValueError("existing typed stage marker differs from manifest")
    try:
        recorded = json.loads(manifest.read_text())
    except (OSError, ValueError) as exc:
        raise ValueError("existing typed stage manifest is invalid") from exc
    if any(recorded.get(k) != v for k, v in expected.items()):
        raise ValueError("existing typed stage source identity differs")
    counts = recorded.get("counts")
    if (not isinstance(counts, dict) or set(counts) != {"bronze", "quarantine"} or
            any(type(n) is not int or n < 0 for n in counts.values()) or
            sum(counts.values()) != expected["row_count"]):
        raise ValueError("existing typed stage counts differ from source day")
    reasons = recorded.get("quarantine_by_reason")
    if (not isinstance(reasons, dict) or
            any(k not in {"wrong_field_count", "unusable_receipt", "outside_source_date"} or
                type(v) is not int or v < 1 for k, v in reasons.items()) or
            sum(reasons.values()) != counts["quarantine"]):
        raise ValueError("existing typed stage quarantine reason totals differ")
    receipts, positions = recorded.get("receipt_count"), recorded.get("valid_position_count")
    if (type(receipts) is not int or receipts != counts["bronze"] or
            type(positions) is not int or not 0 <= positions <= receipts):
        raise ValueError("existing typed stage receipt/position counts differ")
    if recorded.get("schema_sha256") != hashlib.sha256(str(schema).encode()).hexdigest():
        raise ValueError("existing typed stage schema digest differs")
    files = recorded.get("files")
    if not isinstance(files, dict) or set(files) != {"bronze.parquet", "quarantine.parquet"}:
        raise ValueError("existing typed stage file list is incomplete")
    for name, count in (("bronze.parquet", counts["bronze"]),
                        ("quarantine.parquet", counts["quarantine"])):
        file = path / name
        if file.is_symlink() or not file.is_file():
            raise ValueError("existing typed stage file is missing or linked")
        with file.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        if digest != files[name] or pq.read_metadata(file).num_rows != count or not pq.read_schema(file).equals(schema):
            raise ValueError("existing typed stage file digest, row count or schema differs")
    return {**recorded, "path": str(path)}


def write_typed_day(raw_dir: Path, day: str, source_stage_root: Path, output_root: Path,
                    *, batch_rows: int, max_output_bytes: int) -> dict:
    """Convert a verified full-day stage to private typed Parquet bronze/quarantine.

    Both operational budgets are explicit. This local pilot does not implement
    full-year Spark/HDFS conversion, silver grouping, or a published pointer.
    """
    if type(batch_rows) is not int or not 1 <= batch_rows <= 100_000:
        raise ValueError("batch_rows outside bounded local pilot range (1..100000)")
    if type(max_output_bytes) is not int or max_output_bytes < 1:
        raise ValueError("positive integer output budget required")
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise RuntimeError("optional hash-locked PyArrow profile required: requirements-parquet.lock") from exc
    raw_root, out = Path(raw_dir).resolve(), Path(output_root).resolve()
    source_root = Path(source_stage_root).resolve()
    if (out == raw_root or raw_root in out.parents or out == source_root or source_root in out.parents):
        raise ValueError("typed output cannot enter immutable raw or source-stage tree")
    source = stage_day(raw_root, day, source_root)
    if out.resolve() != out or out == raw_root or raw_root in out.parents:
        raise ValueError("typed output root changed or overlaps immutable raw source")
    expected = {"status": "typed_bronze_pilot_not_silver", "source_date": day,
                "source_file": source["source_file"], "source_sha256": source["source_sha256"],
                "source_snapshot": source["source_snapshot"], "source_stage_rows_sha256": source["rows_sha256"],
                "row_count": source["row_count"]}
    schema = _schema(pa)
    out.mkdir(parents=True, exist_ok=True, mode=0o700)
    if out.resolve() != out:
        raise ValueError("typed output root changed before staging")
    dest = out / source["source_snapshot"] / f"date={day}"
    if dest.exists() or dest.is_symlink():
        return _checked_output(dest, expected, schema, pq)
    if shutil.disk_usage(out).free < max_output_bytes:
        raise ValueError("typed output budget exceeds available disk space")
    staging = Path(tempfile.mkdtemp(prefix=".staging-", dir=out))
    paths = {name: staging / f"{name}.parquet" for name in ("bronze", "quarantine")}
    counts = {"bronze": 0, "quarantine": 0}
    reasons = Counter()
    receipts = valid_positions = 0
    digest = hashlib.sha256()
    ordinal = 0
    batches = {"bronze": [], "quarantine": []}
    with pq.ParquetWriter(paths["bronze"], schema, compression="zstd") as bw, \
         pq.ParquetWriter(paths["quarantine"], schema, compression="zstd") as qw:
        writers = {"bronze": bw, "quarantine": qw}
        with (Path(source["path"]) / "rows.jsonl").open("rb") as stream:
            for line in stream:
                digest.update(line)
                ordinal += 1
                try:
                    row = json.loads(line)
                except (ValueError, UnicodeError) as exc:
                    raise ValueError("source staging JSONL is malformed") from exc
                typed = _typed_row(row, source, ordinal)
                branch = row["disposition"]
                receipts += typed["event_time_utc"] is not None
                valid_positions += typed["has_valid_position"]
                batches[branch].append(typed)
                counts[branch] += 1
                if branch == "quarantine":
                    reasons[row["reason"]] += 1
                if len(batches[branch]) >= batch_rows:
                    writers[branch].write_table(pa.Table.from_pylist(batches[branch], schema=schema))
                    batches[branch].clear()
                    if sum(p.stat().st_size for p in paths.values()) > max_output_bytes:
                        raise ValueError("typed output budget exceeded")
            for branch in ("bronze", "quarantine"):
                if batches[branch]:
                    writers[branch].write_table(pa.Table.from_pylist(batches[branch], schema=schema))
                    batches[branch].clear()
    if ordinal != source["row_count"] or digest.hexdigest() != source["rows_sha256"]:
        raise ValueError("source staging file changed during typed conversion")
    total_bytes = sum(p.stat().st_size for p in paths.values())
    if total_bytes > max_output_bytes:
        raise ValueError("typed output budget exceeded")
    if counts["bronze"] + counts["quarantine"] != ordinal:
        raise AssertionError("typed output conservation failed")
    if receipts != counts["bronze"] or valid_positions > receipts or sum(reasons.values()) != counts["quarantine"]:
        raise AssertionError("typed receipt/position/quarantine accounting failed")
    files = {}
    for branch, file in paths.items():
        if pq.read_metadata(file).num_rows != counts[branch] or not pq.read_schema(file).equals(schema):
            raise ValueError("typed output read-back schema or row count differs")
        with file.open("rb") as stream:
            files[file.name] = hashlib.file_digest(stream, "sha256").hexdigest()
            os.fsync(stream.fileno())
    result = {**expected, "counts": counts, "receipt_count": receipts,
              "valid_position_count": valid_positions,
              "quarantine_by_reason": dict(sorted(reasons.items())),
              "files": files, "parquet_bytes": total_bytes,
              "schema_sha256": hashlib.sha256(str(schema).encode()).hexdigest()}
    manifest = staging / "manifest.json"
    with manifest.open("w") as stream:
        json.dump(result, stream, sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    dest.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.mkdir(dest, mode=0o700)  # no-clobber, including concurrent empty destination
    for file in paths.values():
        os.chmod(file, 0o600)
        os.rename(file, dest / file.name)
    os.chmod(manifest, 0o600)
    os.rename(manifest, dest / manifest.name)
    # A changed input stage is never silently promoted to ready typed output.
    if stage_day(raw_root, day, source_root) != source:
        raise ValueError("source stage changed before typed output readiness")
    ready = staging / ".ready"
    with ready.open("x") as stream:
        stream.write(hashlib.sha256((dest / "manifest.json").read_bytes()).hexdigest() + "\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.chmod(ready, 0o600)
    os.link(ready, dest / ".ready")
    _fsync_dir(dest)
    _fsync_dir(dest.parent)
    ready.unlink()
    staging.rmdir()  # only an empty, successful temporary directory; failures are retained
    return {**result, "path": str(dest)}


def verify_typed_day(raw_dir: Path, day: str, source_stage_root: Path, output_root: Path,
                     *, batch_rows: int) -> dict:
    """Stream-compare every typed bronze/quarantine value with the verified source stage.

    Read-only local audit; a passing result does not publish silver or certify HDFS.
    Neither the full source day nor the full Parquet branches are held in memory.
    """
    if type(batch_rows) is not int or not 1 <= batch_rows <= 100_000:
        raise ValueError("batch_rows outside bounded local parity range (1..100000)")
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise RuntimeError("optional hash-locked PyArrow profile required: requirements-parquet.lock") from exc
    if Path(source_stage_root).is_symlink() or not Path(source_stage_root).is_dir():
        raise ValueError("read-only parity requires an existing source stage directory")
    raw_root, source_root, out = (Path(p).resolve() for p in (raw_dir, source_stage_root, output_root))
    if (out == raw_root or raw_root in out.parents or
            out == source_root or source_root in out.parents):
        raise ValueError("typed output cannot enter immutable raw or source-stage tree")
    verified = verify_input_set(raw_root, [day])
    source_hash = verified["source_hashes"][day]
    snapshot = verified["source_snapshot"]
    expected_stage = {"status": "validated_stage_not_lake", "source_date": day,
                      "source_file": file_name(day), "source_sha256": source_hash,
                      "source_snapshot": snapshot, "verified_source_days": verified["source_hashes"],
                      "row_count": verified["row_counts"][day]}
    source = _existing_stage(source_root / snapshot / f"date={day}", expected_stage)
    expected = {"status": "typed_bronze_pilot_not_silver", "source_date": day,
                "source_file": source["source_file"], "source_sha256": source["source_sha256"],
                "source_snapshot": source["source_snapshot"], "source_stage_rows_sha256": source["rows_sha256"],
                "row_count": source["row_count"]}
    dest = out / source["source_snapshot"] / f"date={day}"
    recorded = _checked_output(dest, expected, _schema(pa), pq)
    def rows(branch):
        parquet = pq.ParquetFile(dest / f"{branch}.parquet")
        for batch in parquet.iter_batches(batch_size=batch_rows):
            yield from batch.to_pylist()
    streams = {branch: iter(rows(branch)) for branch in ("bronze", "quarantine")}
    counts = Counter()
    reasons = Counter()
    receipts = valid_positions = 0
    stage_digest = hashlib.sha256()
    with (Path(source["path"]) / "rows.jsonl").open("rb") as stream:
        for ordinal, line in enumerate(stream, 1):
            stage_digest.update(line)
            try:
                staged = json.loads(line)
            except (ValueError, UnicodeError) as exc:
                raise ValueError("source staging JSONL is malformed") from exc
            wanted = _typed_row(staged, source, ordinal)
            branch = wanted["disposition"]
            found = next(streams[branch], None)
            if found is None or found != wanted:
                raise ValueError("typed row value differs from source staging; no row disclosed")
            counts[branch] += 1
            receipts += wanted["event_time_utc"] is not None
            valid_positions += wanted["has_valid_position"]
            if branch == "quarantine":
                reasons[wanted["reason"]] += 1
    if (sum(counts.values()) != source["row_count"] or
            stage_digest.hexdigest() != source["rows_sha256"] or
            any(next(rows, None) is not None for rows in streams.values()) or
            any(counts[branch] != recorded["counts"][branch] or
                counts[branch] != source["counts"][branch] for branch in streams)):
        raise ValueError("typed row counts or source stage digest differ")
    if (recorded["receipt_count"] != receipts or
            recorded["valid_position_count"] != valid_positions or
            recorded["quarantine_by_reason"] != dict(reasons)):
        raise ValueError("typed parity aggregate differs from decoded rows")
    for name, digest in recorded["files"].items():
        with (dest / name).open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
                raise ValueError("typed file changed during row-value parity audit")
    # Stage self-hashes are not a source attestation: compare every adapted row
    # against a fresh decoding of the raw archive, hashing the consumed bytes.
    source_count = 0
    source_mismatch = False
    stage_replayed_digest = hashlib.sha256()
    with (Path(source["path"]) / "rows.jsonl").open("rb") as staged_stream:
        for original in _consumed_rows(raw_root / source["source_file"], day,
                                       source["source_sha256"]):
            source_count += 1
            line = staged_stream.readline()
            stage_replayed_digest.update(line)
            if not line:
                source_mismatch = True
                continue
            canonical = (json.dumps(original, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
            if line != canonical:
                source_mismatch = True
        for extra in iter(lambda: staged_stream.read(1 << 20), b""):
            stage_replayed_digest.update(extra)
            source_mismatch = True
    if (stage_replayed_digest.hexdigest() != stage_digest.hexdigest() or
            stage_replayed_digest.hexdigest() != source["rows_sha256"]):
        raise ValueError("source stage changed between typed and raw parity passes")
    if source_mismatch or source_count != source["row_count"]:
        raise ValueError("source archive and staged row values differ")
    if _existing_stage(source_root / snapshot / f"date={day}", expected_stage) != source:
        raise ValueError("source stage changed before parity completion")
    refreshed = verify_input_set(raw_root, [day])
    if (refreshed["source_snapshot"] != source["source_snapshot"] or
            refreshed["source_hashes"] != source["verified_source_days"] or
            refreshed["row_counts"][day] != source["row_count"]):
        raise ValueError("source archive or ingest manifest changed during parity audit")
    return {**recorded, "status": "full_row_value_parity_local_not_silver",
            "row_count": sum(counts.values())}
