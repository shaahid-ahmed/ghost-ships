#!/usr/bin/env python3
"""Job 2 mapper: one distinct (cell, bin, vessel) line -> 'cell_lat cell_lon bin<TAB>1' (key = 3 fields)."""
import sys


def main() -> int:
    out = sys.stdout
    for line in sys.stdin:
        parts = line.rstrip("\r\n").rstrip("\t").split("\t")
        if len(parts) != 4:
            sys.exit(f"count_mapper: expected cell_lat, cell_lon, bin, mmsi; got {line!r}")
        out.write("\t".join(parts[:3]) + "\t1\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
