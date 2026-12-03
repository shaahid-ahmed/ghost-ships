"""Coverage grid: distinct vessels per (cell, coverage bin). Shared by MapReduce and Spark.

A reference primitive for GS-06, not a coverage verdict: a count of distinct MMSIs that were
heard with a valid position inside a lat/lon cell during one coverage bin. It says those
vessels were received; it says nothing about vessels that were not.

Row rules are the GS-05 bronze adapter's (`lake.bronze.adapt_row`): exactly 17 fields, valid
MMSI, valid calendar timestamp on the file's own source day, and both coordinates classified
valid (sentinels 91/181, out-of-range and malformed values excluded). Every surviving row maps
to one key (cell_lat, cell_lon, bin, mmsi); the grid is the number of distinct MMSIs per
(cell_lat, cell_lon, bin).

Pure stdlib so Hadoop Streaming mappers can import it from the project ZIP.
"""
from __future__ import annotations

import calendar
import csv
import math
import re
from collections import defaultdict

from ghost_ships.ingest.validation import HEADER, classify

SOURCE_RE = re.compile(r"ais-(\d{4}-\d{2}-\d{2})\.csv(?:\.zst)?\Z")
I_MMSI, I_TIME, I_LON, I_LAT = (HEADER.index(c) for c in ("mmsi", "base_date_time", "longitude", "latitude"))
_DAY0: dict[str, int] = {}

# Reasons a physical row produces no key; every row read lands in exactly one bucket.
OUTCOMES = ("keyed", "header", "csv_error", "wrong_field_count", "unusable_receipt",
            "outside_source_date", "no_valid_position")


def source_date_of(path: str) -> str:
    """Source day from a NOAA daily file name (any directory prefix, .csv or .csv.zst)."""
    m = SOURCE_RE.search(str(path).rsplit("/", 1)[-1])
    if not m:
        raise ValueError(f"not a NOAA daily source file name: {path!r}")
    return m.group(1)


def params(cell_deg, bin_minutes) -> tuple[float, int]:
    cell_deg, bin_minutes = float(cell_deg), int(bin_minutes)
    if not (math.isfinite(cell_deg) and 0 < cell_deg <= 10):
        raise ValueError("cell size must be a finite number of degrees in (0, 10]")
    if bin_minutes <= 0 or 1440 % bin_minutes:
        raise ValueError("bin minutes must be a positive divisor of 1440")
    return cell_deg, bin_minutes * 60


def epoch(ts: str) -> int:
    """UTC epoch seconds for an already-validated 'YYYY-MM-DD HH:MM:SS' timestamp."""
    day = ts[:10]
    base = _DAY0.get(day)
    if base is None:
        base = _DAY0[day] = calendar.timegm((int(ts[:4]), int(ts[5:7]), int(ts[8:10]), 0, 0, 0))
    return base + int(ts[11:13]) * 3600 + int(ts[14:16]) * 60 + int(ts[17:19])


def row_key(fields: list[str], source_date: str, cell_deg: float, bin_s: int):
    """(outcome, key) for one parsed row; key = (cell_lat, cell_lon, bin, mmsi) or None."""
    if fields == HEADER:
        return "header", None
    if len(fields) != len(HEADER):
        return "wrong_field_count", None
    mmsi, ts = fields[I_MMSI], fields[I_TIME]
    if classify("mmsi", mmsi) != "valid" or classify("base_date_time", ts) != "valid":
        return "unusable_receipt", None
    if ts[:10] != source_date:
        return "outside_source_date", None
    if classify("latitude", fields[I_LAT]) != "valid" or classify("longitude", fields[I_LON]) != "valid":
        return "no_valid_position", None
    lat, lon = float(fields[I_LAT]), float(fields[I_LON])
    return "keyed", (math.floor(lat / cell_deg), math.floor(lon / cell_deg), epoch(ts) // bin_s, mmsi)


def line_key(line: str, source_date: str, cell_deg: float, bin_s: int):
    """Same as row_key for one raw CSV line (Hadoop Streaming hands mappers lines)."""
    try:
        fields = next(csv.reader([line.rstrip("\r\n")]))
    except (csv.Error, StopIteration):
        return "csv_error", None
    return row_key(fields, source_date, cell_deg, bin_s)


def format_key(key) -> str:
    return "\t".join(map(str, key))


def oracle(lines_by_source, cell_deg, bin_minutes) -> tuple[dict, dict]:
    """Single-process reference: {(cell_lat, cell_lon, bin): distinct MMSIs} and outcome counts."""
    cell_deg, bin_s = params(cell_deg, bin_minutes)
    vessels, outcomes = defaultdict(set), dict.fromkeys(OUTCOMES, 0)
    for source, lines in lines_by_source:
        day = source_date_of(source)
        for line in lines:
            outcome, key = line_key(line, day, cell_deg, bin_s)
            outcomes[outcome] += 1
            if key:
                vessels[key[:3]].add(key[3])
    return {k: len(v) for k, v in vessels.items()}, outcomes
