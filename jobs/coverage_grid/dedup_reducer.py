#!/usr/bin/env python3
"""Job 1 reducer and combiner: keep one copy of each (cell_lat, cell_lon, bin, mmsi).

Input is sorted by the full key, so duplicates are adjacent. Idempotent, hence safe as a
combiner (run with --combiner so its counter is not added to the reducer's). Streaming may append an empty value after the key; trailing tabs are dropped.
"""
import sys


def main() -> int:
    role = "combiner" if "--combiner" in sys.argv[1:] else "reducer"
    prev, out, kept = None, sys.stdout, 0
    for line in sys.stdin:
        key = line.rstrip("\r\n").rstrip("\t")
        if key.count("\t") != 3:
            sys.exit(f"dedup_reducer: malformed key {key!r}")
        if key != prev:
            out.write(key + "\n")
            prev, kept = key, kept + 1
    name = "distinct_cell_bin_vessels" if role == "reducer" else "combiner_output_records"
    sys.stderr.write(f"reporter:counter:coverage_grid,{name},{kept}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
