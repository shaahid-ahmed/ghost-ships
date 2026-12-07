"""Bounded in-memory GS-05 receipt/position projection; no persistent lake writer."""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import date
import re

from ghost_ships.ingest.validation import HEADER
from ghost_ships.lake.bronze import adapt_row, position_view, stable_row_key

HEARD_AT_FIELDS = (
    "date", "source_date", "source_file", "source_sha256", "source_row_key",
    "source_snapshot", "schema_version", "mmsi", "event_time_utc", "longitude",
    "latitude", "has_valid_position", "qc_flags", "same_time_conflict",
    "duplicate_multiplicity",
)


def project_evidence(records, *, source_date: str, source_sha256: str,
                     source_file: str, source_snapshot: str, max_records: int) -> dict:
    """Exhaust a bounded iterable before exposing any projected row; no publication occurs."""
    if type(max_records) is not int or max_records < 1:
        raise ValueError("max_records must be a positive integer")
    if date.fromisoformat(source_date).isoformat() != source_date:
        raise ValueError("source_date must be canonical YYYY-MM-DD")
    stable_row_key(source_sha256, 1)  # validate the content-hash shape even for an empty day
    if source_file != f"ais-{source_date}.csv.zst":
        raise ValueError("source_file must match source_date")
    if not isinstance(source_snapshot, str) or not re.fullmatch(r"[0-9a-f]{64}", source_snapshot):
        raise ValueError("source_snapshot must be a lowercase SHA-256 identifier")
    staged = []
    seen_keys = set()
    for record in records:
        if len(staged) >= max_records:
            raise ValueError("bounded view exceeds max_records; no partial result")
        if (record["source_date"] != source_date or record["source_sha256"] != source_sha256 or
                record["source_row_key"] != stable_row_key(source_sha256, record["source_ordinal"])):
            raise ValueError("record provenance differs from the declared source")
        if record["source_row_key"] in seen_keys:
            raise ValueError("duplicate source_row_key in projected input")
        try:
            fields = (record["raw_fields"] if "raw_fields" in record else
                      [record["raw"][name] for name in HEADER])
            verified = adapt_row(fields, source_date=source_date,
                                 source_sha256=source_sha256,
                                 ordinal=record["source_ordinal"])
        except (KeyError, TypeError) as exc:
            raise ValueError("adapted row lacks frozen raw source fields") from exc
        if record != verified:
            raise ValueError("adapted row differs from frozen raw source fields")
        seen_keys.add(verified["source_row_key"])
        staged.append(verified)
    bronze = [r for r in staged if r["disposition"] == "bronze"]
    quarantine = [r for r in staged if r["disposition"] == "quarantine"]
    def exact(r):
        return tuple(r["raw"][name] for name in HEADER)

    multiplicities = Counter(exact(r) for r in bronze)
    positioned_by_receipt = defaultdict(set)
    for r in bronze:
        if r["position"] is not None:
            positioned_by_receipt[(r["raw"]["mmsi"], r["heard_at"])].add(r["position"])
    conflicting = {key for key, fixes in positioned_by_receipt.items() if len(fixes) > 1}
    heard_at, positions = [], []
    for r in bronze:
        multiplicity = multiplicities[exact(r)]
        raw = r["raw"]
        conflict = (raw["mmsi"], r["heard_at"]) in conflicting
        lon, lat = r["position"] if r["position"] is not None else (None, None)
        heard_at.append({
            "date": r["heard_at"][:10], "source_date": source_date,
            "source_file": source_file, "source_sha256": source_sha256,
            "source_row_key": r["source_row_key"], "source_snapshot": source_snapshot,
            "schema_version": r["schema_version"], "mmsi": raw["mmsi"],
            "event_time_utc": r["heard_at"], "longitude": lon, "latitude": lat,
            "has_valid_position": r["position"] is not None,
            "qc_flags": list(r["qc_flags"]), "same_time_conflict": conflict,
            "duplicate_multiplicity": multiplicity,
        })
        position = position_view(r, source_snapshot=source_snapshot, source_file=source_file,
                                 same_time_conflict=conflict, duplicate_multiplicity=multiplicity)
        if position is not None:
            positions.append(position)
    counts = {"raw": len(staged), "bronze": len(bronze), "quarantine": len(quarantine),
              "heard_at": len(heard_at), "positions": len(positions)}
    if counts["raw"] != counts["bronze"] + counts["quarantine"] or counts["bronze"] != counts["heard_at"]:
        raise AssertionError("row conservation failed")
    return {"bronze": bronze, "quarantine": quarantine, "heard_at": heard_at,
            "positions": positions, "counts": counts}
