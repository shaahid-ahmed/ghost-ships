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
