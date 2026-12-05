"""Coverage grid: distinct vessels per (cell, coverage bin). Shared by MapReduce and Spark.

A reference primitive for GS-06, not a coverage verdict: a count of distinct MMSIs that were
heard with a valid position inside a lat/lon cell during one coverage bin. It says those
vessels were received; it says nothing about vessels that were not.

Row rules are the GS-05 bronze adapter's (`lake.bronze.adapt_row`): exactly 17 fields, valid
MMSI, valid calendar timestamp on the file's own source day, and both coordinates classified
valid (sentinels 91/181, out-of-range and malformed values excluded). Every surviving row maps
to one key (cell_lat, cell_lon, bin, mmsi); the grid is the number of distinct MMSIs per
(cell_lat, cell_lon, bin).

Cells use exact decimal arithmetic on the coordinate TEXT: cell = floor(value / size), so
40.8 with 0.1 is cell 408 and -74.05 is -741 (binary floats would give 407 and boundary drift).
The size is taken as its shortest decimal form (config 0.1 -> Decimal("0.1")).

Hadoop TextInputFormat and Spark's text reader split on every newline, but GS-05's CSV reader
accepts a quoted field that contains a newline. Such a record would silently break into two bad
lines in MapReduce and Spark, so those paths require a line-framed day: `line_framing` scans a
day with the GS-05 reader and `require_line_framed` refuses one with any multi-line record. The
oracle reads logical CSV records with that same reader, so it does not share the line-split
assumption it is meant to check.

Pure stdlib so Hadoop Streaming mappers can import it from the project ZIP.
"""
from __future__ import annotations

import calendar
import csv
import io
import re
from collections import defaultdict
from decimal import Decimal, InvalidOperation

from ghost_ships.ingest.validation import HEADER, _records, classify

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


def params(cell_deg, bin_minutes) -> tuple[Decimal, int]:
    """(cell size as an exact Decimal, bin seconds). Floats use their shortest decimal form."""
    try:
        cell = Decimal(repr(cell_deg)) if isinstance(cell_deg, float) else Decimal(str(cell_deg).strip())
    except InvalidOperation:
        raise ValueError(f"cell size is not a number: {cell_deg!r}") from None
    if not (cell.is_finite() and 0 < cell <= 10):
        raise ValueError("cell size must be a finite number of degrees in (0, 10]")
    bin_minutes = int(bin_minutes)
    if bin_minutes <= 0 or 1440 % bin_minutes:
        raise ValueError("bin minutes must be a positive divisor of 1440")
    return cell, bin_minutes * 60


def cell_index(value: str, cell: Decimal) -> int:
    """floor(value / cell) computed exactly on the decimal text (value already classified valid)."""
    d = Decimal(value)
    q, r = divmod(d, cell)           # exact integer quotient, truncated toward zero
    if r and d < 0:
        q -= 1                       # floor for negatives
    return int(q)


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
    return "keyed", (cell_index(fields[I_LAT], cell_deg), cell_index(fields[I_LON], cell_deg),
                     epoch(ts) // bin_s, mmsi)


def line_key(line: str, source_date: str, cell_deg: float, bin_s: int):
    """Same as row_key for one raw CSV line (Hadoop Streaming hands mappers lines)."""
    try:
        fields = next(csv.reader([line.rstrip("\r\n")]))
    except (csv.Error, StopIteration):
        return "csv_error", None
    return row_key(fields, source_date, cell_deg, bin_s)


def format_key(key) -> str:
    return "\t".join(map(str, key))


def _text_stream(source):
    """A readline()-able text stream from an open file or an iterable of physical lines."""
    if hasattr(source, "readline"):
        return source
    return io.StringIO("".join(l if l.endswith("\n") else l + "\n" for l in source))


def oracle(sources, cell_deg, bin_minutes) -> tuple[dict, dict]:
    """Single-process reference over LOGICAL CSV records (the GS-05 reader, multi-line aware).

    sources: [(file name, open text file or iterable of lines)]. A CSV syntax error fails closed,
    as it does for a GS-05 source day. Returns ({(cell_lat, cell_lon, bin): vessels}, outcomes).
    """
    cell_deg, bin_s = params(cell_deg, bin_minutes)
    vessels, outcomes = defaultdict(set), dict.fromkeys(OUTCOMES, 0)
    for source, lines in sources:
        day = source_date_of(source)
        try:
            for fields in _records(_text_stream(lines)):
                outcome, key = row_key(fields, day, cell_deg, bin_s)
                outcomes[outcome] += 1
                if key:
                    vessels[key[:3]].add(key[3])
        except csv.Error as exc:
            raise ValueError(f"{source}: CSV syntax error; the source day fails closed") from exc
    return {k: len(v) for k, v in vessels.items()}, outcomes


class _LineCounter:
    def __init__(self, stream):
        self.stream, self.lines = stream, 0

    def readline(self, size=-1):
        line = self.stream.readline(size)
        if line.endswith("\n") or (line and len(line) != size):
            self.lines += 1
        return line


def line_framing(stream) -> dict:
    """Physical lines vs logical CSV records (GS-05 reader) for one source day."""
    counter = _LineCounter(stream)
    try:
        records = sum(1 for _ in _records(counter))
    except csv.Error as exc:
        raise ValueError("CSV syntax error; the source day fails closed") from exc
    return {"physical_lines": counter.lines, "records": records,
            "multiline_records": counter.lines - records}


def require_line_framed(stream, name="source") -> dict:
    """Refuse a day that MapReduce/Spark line readers would split differently from GS-05."""
    framing = line_framing(stream)
    if framing["multiline_records"]:
        raise ValueError(f"{name}: {framing['multiline_records']} CSV record(s) span several lines; "
                         "Hadoop/Spark line readers would break them, so the grid is not computed")
    return framing


def read_grid(lines) -> dict:
    """Strictly parse a grid TSV (cell_lat, cell_lon, bin, vessels): no duplicates, counts >= 1."""
    grid = {}
    for n, line in enumerate(lines, 1):
        parts = line.rstrip("\r\n").split("\t")
        if len(parts) != 4:
            raise ValueError(f"grid line {n}: expected 4 tab-separated fields, got {len(parts)}")
        try:
            a, b, c, v = (int(p) for p in parts)
        except ValueError:
            raise ValueError(f"grid line {n}: non-integer field") from None
        if v < 1:
            raise ValueError(f"grid line {n}: vessel count must be >= 1, got {v}")
        if (a, b, c) in grid:
            raise ValueError(f"grid line {n}: duplicate cell/bin {(a, b, c)}")
        grid[(a, b, c)] = v
    return grid
