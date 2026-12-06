#!/usr/bin/env python3
"""Job 1 mapper: raw NOAA daily CSV lines -> one key per kept row: cell_lat, cell_lon, bin, mmsi.

All four tab-separated fields are the key (stream.num.map.output.key.fields=4), so the shuffle
groups identical (cell, bin, vessel) tuples. Row rules: coverage_grid.row_key (= GS-05 adapter).
The source day comes from the input file name Hadoop exports as mapreduce_map_input_file.
Per-outcome row counts are reported as Hadoop counters (group coverage_grid).
"""
import argparse
import io
import os
import sys

# Hadoop links -files entries into the task directory from separate cache folders, so look for
# the shipped project ZIP in the working directory; fall back to src/ in a checkout.
for _p in (os.path.join(os.getcwd(), "ghost_ships.zip"),
           os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "src")):
    if os.path.exists(_p):
        sys.path.insert(0, _p)
        break
from ghost_ships.detectors import coverage_grid as g  # noqa: E402


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--cell-deg", required=True)
    ap.add_argument("--bin-minutes", required=True)
    args = ap.parse_args(argv)
    cell_deg, bin_s = g.params(args.cell_deg, args.bin_minutes)
    source = os.environ.get("mapreduce_map_input_file") or os.environ.get("map_input_file")
    if not source:
        sys.exit("dedup_mapper: Hadoop did not export the input file name; cannot know the source day")
    day = g.source_date_of(source)
    counts = dict.fromkeys(g.OUTCOMES, 0)
    out = sys.stdout
    for line in io.TextIOWrapper(sys.stdin.buffer, encoding="utf-8", errors="replace", newline=""):
        outcome, key = g.line_key(line, day, cell_deg, bin_s)
        counts[outcome] += 1
        if key:
            out.write(g.format_key(key) + "\n")
    for name, n in counts.items():
        if n:
            sys.stderr.write(f"reporter:counter:coverage_grid,{name},{n}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
