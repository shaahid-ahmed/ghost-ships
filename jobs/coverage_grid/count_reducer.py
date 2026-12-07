#!/usr/bin/env python3
"""Job 2 reducer and combiner: sum the per-vessel ones into distinct vessels per (cell, bin).

Job 1 already removed repeated reports, so the sum is a distinct-vessel count. Summing is
associative, so the same script is the combiner. Output: cell_lat, cell_lon, bin, vessels.
"""
import sys


def main() -> int:
    cur, total, out = None, 0, sys.stdout
    for line in sys.stdin:
        parts = line.rstrip("\r\n").split("\t")
        if len(parts) != 4:
            sys.exit(f"count_reducer: malformed line {line!r}")
        key, n = "\t".join(parts[:3]), int(parts[3])
        if key != cur:
            if cur is not None:
                out.write(f"{cur}\t{total}\n")
            cur, total = key, 0
        total += n
    if cur is not None:
        out.write(f"{cur}\t{total}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
