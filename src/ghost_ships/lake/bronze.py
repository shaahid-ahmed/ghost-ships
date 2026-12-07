"""Evidence-preserving row adapter for GS-05; no Parquet publication here."""
from __future__ import annotations

import datetime
import hashlib
import re
import csv

from ghost_ships.ingest.validation import HEADER, SCHEMA_VERSION, classify, _records

_SHA256 = re.compile(r"[0-9a-f]{64}\Z")


def stable_row_key(source_sha256: str, ordinal: int) -> str:
    """Distinguish physical source rows even if their contents/times are identical."""
    if not isinstance(source_sha256, str) or not _SHA256.fullmatch(source_sha256):
        raise ValueError("source sha256 must be a lowercase 64-character hex digest")
    if type(ordinal) is not int or ordinal < 1:
        raise ValueError("ordinal must be a positive physical data-row index")
    return hashlib.sha256(f"{source_sha256}:{ordinal}".encode("ascii")).hexdigest()


def adapt_row(fields: list[str], *, source_date: str, source_sha256: str,
              ordinal: int) -> dict:
    """Preserve raw columns, receipt and QC separately; quarantine unusable rows.

    A syntactically broken CSV record cannot safely be resynchronized by this adapter;
    the stream parser must fail the day closed and preserve the input for inspection.
    """
    datetime.date.fromisoformat(source_date)
    key = stable_row_key(source_sha256, ordinal)
    base = {"source_row_key": key, "source_sha256": source_sha256,
            "source_date": source_date, "source_ordinal": ordinal,
            "schema_version": SCHEMA_VERSION, "heard_at": None,
            "position": None, "qc_flags": []}
    if len(fields) != len(HEADER):
        return {**base, "disposition": "quarantine", "reason": "wrong_field_count",
                "raw_fields": list(fields)}
    raw = dict(zip(HEADER, fields))
    states = {name: classify(name, raw[name]) for name in HEADER}
    flags = [f"{name}:{state}" for name, state in states.items() if state != "valid"]
    base.update(raw=raw, qc_flags=flags)
    if states["mmsi"] != "valid" or states["base_date_time"] != "valid":
        return {**base, "disposition": "quarantine", "reason": "unusable_receipt"}
    if raw["base_date_time"][:10] != source_date:
        return {**base, "disposition": "quarantine", "reason": "outside_source_date"}
    base["heard_at"] = raw["base_date_time"].replace(" ", "T") + "Z"
    if states["longitude"] == states["latitude"] == "valid":
        base["position"] = (float(raw["longitude"]), float(raw["latitude"]))
    return {**base, "disposition": "bronze", "reason": None}


def iter_evidence(stream, *, source_date: str, source_sha256: str):
    """Yield physical data rows, including malformed widths, in source order.

    Caller must stage and validate the *whole* stream before publishing: a later
    decoder/CSV syntax error invalidates the entire day, not just the final row.
    """
    rows = _records(stream)
    try:
        if next(rows, None) != HEADER:
            raise ValueError("CSV header differs from frozen 2024 schema")
        for ordinal, fields in enumerate(rows, 1):
            yield adapt_row(fields, source_date=source_date,
                            source_sha256=source_sha256, ordinal=ordinal)
    except csv.Error as exc:
        raise ValueError("CSV syntax error in source; abort day before publication") from exc


def position_view(evidence: dict, *, source_snapshot: str, source_file: str,
                  same_time_conflict: bool, duplicate_multiplicity: int) -> dict | None:
    """GS-07 handoff: positioned receipts only; never repair or choose conflicts.

    Snapshot shape, same-time conflict and duplicate multiplicity are mandatory
    upstream inputs, not optimistic defaults. This function cannot authenticate
    a snapshot against a manifest; it is an in-memory contract, not a persisted
    silver table or proof of verified input content.
    """
    if not isinstance(source_snapshot, str) or not _SHA256.fullmatch(source_snapshot):
        raise ValueError("source_snapshot must be a lowercase 64-character hex digest")
    if not isinstance(source_file, str) or source_file != f"ais-{evidence['source_date']}.csv.zst":
        raise ValueError("source_file must match source_date NOAA daily naming")
    if type(same_time_conflict) is not bool:
        raise ValueError("same_time_conflict must be explicitly determined")
    if type(duplicate_multiplicity) is not int or duplicate_multiplicity < 1:
        raise ValueError("duplicate_multiplicity must be a positive integer")
    if evidence["disposition"] != "bronze" or evidence["position"] is None:
        return None
    raw = evidence["raw"]
    lon, lat = evidence["position"]
    speed = float(raw["sog"]) if classify("sog", raw["sog"]) == "valid" else None
    return {
        "date": evidence["heard_at"][:10], "source_date": evidence["source_date"],
        "source_file": source_file, "source_sha256": evidence["source_sha256"],
        "source_row_key": evidence["source_row_key"], "source_snapshot": source_snapshot,
        "schema_version": evidence["schema_version"],
        "mmsi": raw["mmsi"], "event_time_utc": evidence["heard_at"],
        "longitude": lon, "latitude": lat, "sog_knots": speed,
        "qc_flags": list(evidence["qc_flags"]),
        "same_time_conflict": same_time_conflict,
        "duplicate_multiplicity": duplicate_multiplicity,
    }
