"""Bounded-memory validation of the published 2024 CSV contract.

Reports are aggregate metadata only; no AIS records or identifiers are emitted.
"""
from __future__ import annotations

import csv
import datetime
import hashlib
import io
import math
from pathlib import Path
import re
import subprocess
import tempfile

HEADER = "mmsi,base_date_time,longitude,latitude,sog,cog,heading,vessel_name,imo,call_sign,vessel_type,status,length,width,draft,cargo,transceiver".split(",")
SCHEMA_VERSION = "noaa-ais-2024-snake-case-v1"
PARSER_VERSION = "ghost-ships-csv-v1"
# GS-05 #22: records that the frozen CSV parser frames cleanly but whose field
# count is not the frozen width are quarantined row-by-row (blank line or
# wrong field count), never silently dropped and never failing the whole day.
# Genuinely unrecoverable corruption (non-UTF-8, CSV syntax error, bad header,
# decoder failure, no data rows) still fails the day closed. Bumping this
# version changes the disposition policy and therefore stage/typed identity.
QUARANTINE_POLICY_VERSION = "ghost-ships-quarantine-v1"
UTC_PROVENANCE = {
    "source": "https://www.fisheries.noaa.gov/inport/item/73064",
    "dictionary": "https://coast.noaa.gov/data/marinecadastre/ais/data-dictionary.pdf",
    "interpretation": "Zone-free YYYY-MM-DD HH:MM:SS strings interpreted as UTC, not local time",
    "evidence": "2024 process step: dates exported as UTC strings; docs/data_dictionary.md",
}
CATEGORIES = ("valid", "missing", "malformed", "sentinel", "invalid", "format_unavailable")


# Legacy AIS in-band "unavailable" sentinels. MEASURED ABSENT in the real 2024
# csv2/csv2024 export (0 of 33,923,300 rows across four seasonally-spread days;
# docs/gs05_source_convention_scan.json). That export uses the NOAA Marine Cadastre
# 2025-present schema, where "unavailable" is a BLANK (null), not an in-band value
# (docs/data_dictionary.md, "2024-export sentinel/code authority — resolved").
# These are kept as a defensive flag only: raw values are never repaired, and the
# NOAA FAQ scopes heading 511 to pre-2015 data. Zero dimensions stay numeric;
# 2025-present code-table (vessel_type/status/cargo) domains are not applied as
# rejection filters.
SENTINELS = {"longitude": 181.0, "latitude": 91.0, "sog": 102.3,
             "cog": 360.0, "heading": 511.0}
SENTINEL_POLICY = {
    "values": SENTINELS,
    "interpretation": "legacy AIS in-band sentinels; measured absent in the 2024 csv2 export "
                      "(blank=unavailable per the 2025-present dictionary); defensive flag only",
    "blank": "the exact empty CSV value is 'missing' (the export's null convention); whitespace is not repaired",
    "code_domains": "2025-present vessel_type/status/cargo lookup domains recorded for interpretation, not applied as filters",
    "authority": "docs/data_dictionary.md (resolved); evidence docs/gs05_source_convention_scan.json",
}
NUMERIC = {"longitude", "latitude", "sog", "cog", "heading", "vessel_type",
           "status", "length", "width", "draft", "cargo"}
INTEGER = {"heading", "vessel_type", "status", "cargo"}
DIGITS = re.compile(r"[0-9]+\Z")
MMSI = re.compile(r"[0-9]{9}\Z")
IMO = re.compile(r"IMO[0-9]{7}\Z")
TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}\Z")
NUMBER = re.compile(r"[+-]?(?:(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?|nan|inf(?:inity)?)\Z", re.IGNORECASE)
MAX_RECORD_CHARS = 1 << 20


def classify(name: str, value: str) -> str:
    if value == "":
        return "missing"
    if name == "mmsi":
        return "valid" if MMSI.fullmatch(value) else "malformed"
    if name == "base_date_time":
        if not TIMESTAMP.fullmatch(value):
            return "malformed"
        try:
            datetime.datetime.fromisoformat(value)
        except ValueError:
            return "invalid"
        return "valid"
    if name == "imo":
        return "valid" if IMO.fullmatch(value) else "malformed"
    if name == "transceiver":
        return "valid" if value in {"A", "B"} else "invalid"
    if name not in NUMERIC:
        return "valid"
    if not NUMBER.fullmatch(value):
        return "malformed"
    try:
        number = float(value)
    except ValueError:
        return "malformed"
    if not math.isfinite(number):
        return "invalid"
    if name in INTEGER and not DIGITS.fullmatch(value):
        return "malformed"
    if number == SENTINELS.get(name):
        return "sentinel"
    if name == "longitude":
        return "valid" if -180 <= number <= 180 else "invalid"
    if name == "latitude":
        return "valid" if -90 <= number <= 90 else "invalid"
    if name in {"cog", "heading"}:
        return "valid" if 0 <= number < 360 else "invalid"
    return "valid" if number >= 0 else "invalid"


def inspect_csv(stream, date: str) -> dict:
    try:
        return _inspect_csv(stream, date)
    except csv.Error as exc:
        # Parser text can contain source values: emit location, never raw records.
        raise ValueError("CSV syntax error or field exceeds bounded parser limit") from exc


def _inspect_csv(stream, date: str) -> dict:
    reader = _records(stream)
    header = next(reader, None)
    if header != HEADER:
        raise ValueError("CSV header differs from frozen 2024 physical schema")
    fields: dict[str, dict[str, int]] = {name: dict.fromkeys(CATEGORIES, 0) for name in HEADER}
    total = receipts = positions = format_invalid = flagged = 0
    blank_records = wrong_field_count = 0
    minimum = maximum = None
    outside = valid_times = 0
    for row in reader:
        total += 1
        if len(row) != len(HEADER):
            format_invalid += 1
            if len(row) == 0:
                blank_records += 1
            else:
                wrong_field_count += 1
            for counts in fields.values():
                counts["format_unavailable"] += 1
            continue
        states = [classify(name, value) for name, value in zip(HEADER, row)]
        flagged += any(state != "valid" for state in states)
        for name, state in zip(HEADER, states):
            fields[name][state] += 1
        if states[1] == "valid":
            stamp = row[1]
            valid_times += 1
            minimum = stamp if minimum is None else min(minimum, stamp)
            maximum = stamp if maximum is None else max(maximum, stamp)
            outside += stamp[:10] != date
        receipt = states[0] == states[1] == "valid"
        receipts += receipt
        positions += receipt and states[2] == states[3] == "valid"
    return {
        "row_count": total, "header": header, "schema_version": SCHEMA_VERSION,
        "format_valid": not format_invalid, "scan_complete": True,
        "parser_version": PARSER_VERSION, "utc_provenance": dict(UTC_PROVENANCE),
        "quarantine_policy_version": QUARANTINE_POLICY_VERSION,
        "structural_disposition": {
            "bronze_candidate": total - format_invalid, "quarantine": format_invalid,
            "by_reason": {"blank_record": blank_records, "wrong_field_count": wrong_field_count},
        },
        "sentinel_policy": SENTINEL_POLICY,
        "time_coverage": {
            "minimum_utc": minimum.replace(" ", "T") + "Z" if minimum else None,
            "maximum_utc": maximum.replace(" ", "T") + "Z" if maximum else None,
            "outside_source_date": outside, "valid_timestamps": valid_times,
        },
        "fields": fields, "row_disposition": {"format_invalid": format_invalid, "parsed": total - format_invalid},
        "qc_disposition": {"no_flags": total - format_invalid - flagged, "flagged": flagged},
        "receipt_disposition": {"usable": receipts, "unusable": total - receipts},
        "position_disposition": {"usable": positions, "unusable": receipts - positions,
                                 "no_receipt": total - receipts},
    }


def _records(stream):
    """Limit an entire CSV record, including quoted multiline records/columns."""
    remaining = MAX_RECORD_CHARS

    def lines():
        nonlocal remaining
        while True:
            line = stream.readline(remaining + 1)
            if not line:
                return
            remaining -= len(line)
            if remaining < 0:
                raise ValueError("CSV record exceeds bounded record size limit")
            yield line

    reader = csv.reader(lines(), strict=True)
    while True:
        remaining = MAX_RECORD_CHARS
        row = next(reader, None)
        if row is None:
            return
        yield row


class ValidationError(ValueError):
    """Integrity failure with aggregate diagnostics, never raw CSV records."""

    def __init__(self, message: str, report: dict):
        super().__init__(message)
        self.report = report


def validate_file(path: Path, date: str, *, decoder: str = "zstd") -> dict:
    """Hash and exhaustively decode a file. Decoder EOF alone is NOT success.

    The decoder window is capped at 128 MiB; Python holds one CSV record (csv's
    default 128 KiB field bound) and fixed-size aggregate counters, not a day of rows.
    stderr goes to scratch disk, not a pipe that could deadlock the decoder.
    """
    path = Path(path)
    report = {"status": "failed", "scan_complete": False, "path": str(path.resolve()),
              "date": date, "schema_version": SCHEMA_VERSION, "parser_version": PARSER_VERSION,
              "decoder": decoder, "decoder_returncode": None, "decoder_error": None}
    try:
        before = path.stat()
        digest = hashlib.sha256()
        with path.open("rb") as source:
            for block in iter(lambda: source.read(1 << 20), b""):
                digest.update(block)
        report.update(sha256=digest.hexdigest(), local_bytes=before.st_size)
        with tempfile.TemporaryFile() as errors:
            try:
                process = subprocess.Popen(
                    [decoder, "-q", "-d", "-c", "-M128MB", "--", str(path)],
                    stdout=subprocess.PIPE, stderr=errors)
            except OSError as exc:
                raise ValueError("zstd decoder unavailable") from exc
            parse_error = None
            try:
                assert process.stdout is not None  # PIPE above always supplies a binary stream.
                with io.TextIOWrapper(process.stdout, encoding="utf-8", errors="strict", newline="") as text:
                    report.update(inspect_csv(text, date))
            except (ValueError, UnicodeError) as exc:
                parse_error = str(exc)
                # An invalid header/CSV cannot be made complete by draining it.
                if process.poll() is None:
                    process.terminate()
            finally:
                process.wait()
            report["decoder_returncode"] = process.returncode
            errors.seek(0)
            report["decoder_error"] = errors.read(4096).decode("utf-8", errors="replace") or None
            if process.returncode != 0:
                raise ValueError("zstd decoder failed (corrupt/truncated frame or parser termination)")
            if parse_error:
                raise ValueError(parse_error)
        after = path.stat()
        if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (
                after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns):
            raise ValueError("source file changed during validation")
        # GS-05 #22: cleanly-framed wrong-width/blank records are quarantined
        # row-by-row downstream (see structural_disposition), not fatal. Only a
        # file with no data rows at all fails here; unrecoverable corruption
        # (header, CSV syntax, non-UTF-8, decoder) already raised above.
        if not report["row_count"]:
            raise ValueError("daily file has no data rows")
        report["status"] = "validated"
        return report
    except (OSError, ValueError) as exc:
        report.update(status="failed", scan_complete=False, error=str(exc))
        raise ValidationError(str(exc), report) from exc
