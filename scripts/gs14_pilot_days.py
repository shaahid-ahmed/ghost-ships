#!/usr/bin/env python3
"""GS-14: preselect one pilot day per 2024 evaluation month, before any month run (PO rule, #15).

Every month report in ``yarn_month`` mode needs an earlier, independently run one-day pilot of a
day inside that month. The PO decided on #15 that each month needs its own preselected pilot day,
and that the 2024-02-05 pilot applies only to February. "Preselected" only means something if the
days are fixed before anyone has seen a month's output, so this script:

* reads no AIS data, no detector output and no run record: only the calendar and a fixed seed;
* keeps February's already-reviewed pilot day (2024-02-05);
* picks every other month's day as ``sha256("gs14-pilot-v1|<seed>|<YYYY-MM>") mod days_in_month``;
* writes the selection once (never overwrites), so a later re-pick shows up as a new file.

  python3 scripts/gs14_pilot_days.py --seed 6513 --out docs/gs14_pilot_days_2024.json

Anyone can recompute the days from the seed; ``--check FILE`` does that and exits 1 on any
difference.
"""
from __future__ import annotations

import argparse
import calendar
import hashlib
import json
import os
import pathlib
import sys

YEAR = 2024
RULE = "gs14-pilot-v1"
FIXED = {"2024-02": {"day": "2024-02-05", "why": "the existing reviewed pilot (docs/q1_pilot_summary.json); "
                                                  "PO on #15: it applies only to February"}}


def month_days(month: str) -> list[str]:
    y, m = map(int, month.split("-"))
    return [f"{y:04d}-{m:02d}-{d:02d}" for d in range(1, calendar.monthrange(y, m)[1] + 1)]


def pick(month: str, seed: int) -> str:
    days = month_days(month)
    digest = hashlib.sha256(f"{RULE}|{seed}|{month}".encode()).hexdigest()
    return days[int(digest, 16) % len(days)]


def select(seed: int) -> dict:
    if type(seed) is not int or seed < 0:
        raise ValueError("seed must be a non-negative integer")
    months = [f"{YEAR}-{m:02d}" for m in range(1, 13)]
    pilots = {}
    for month in months:
        if month in FIXED:
            pilots[month] = {"day": FIXED[month]["day"], "method": "fixed", "why": FIXED[month]["why"]}
        else:
            pilots[month] = {"day": pick(month, seed), "method": "seeded"}
    return {"kind": "gs14_pilot_days", "year": YEAR, "rule": RULE, "seed": seed,
            "method": "day = month_days[int(sha256(f'{rule}|{seed}|{YYYY-MM}'), 16) % len(month_days)]; "
                      "February keeps its reviewed pilot",
            "inputs": "calendar and seed only; no AIS data, detector output or run record is read",
            "decision": "PO on #15: one preselected, independently run and reviewed pilot day inside each "
                        "evaluation month; a month without its own reviewed pilot stays incomplete",
            "pilots": pilots}


def check(record: dict) -> list[str]:
    """Differences between a committed selection and a recomputation from its own seed."""
    try:
        expected = select(record["seed"])
    except (KeyError, ValueError) as e:
        return [f"unreadable selection: {e}"]
    problems = [f"{k} differs" for k in ("kind", "year", "rule") if record.get(k) != expected[k]]
    for month, want in expected["pilots"].items():
        got = (record.get("pilots") or {}).get(month, {}).get("day")
        if got != want["day"]:
            problems.append(f"{month}: {got!r} is not the seeded day {want['day']!r}")
    extra = sorted(set(record.get("pilots") or {}) - set(expected["pilots"]))
    if extra:
        problems.append(f"unexpected months {extra}")
    return problems


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--seed", type=int)
    ap.add_argument("--out")
    ap.add_argument("--check", metavar="FILE", help="recompute a committed selection and compare")
    args = ap.parse_args(argv)
    if args.check:
        problems = check(json.loads(pathlib.Path(args.check).read_text()))
        print(json.dumps({"ok": not problems, "problems": problems}, indent=1))
        return 1 if problems else 0
    if args.seed is None or not args.out:
        ap.error("--seed and --out are required unless --check is given")
    record = select(args.seed)
    fd = os.open(args.out, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)  # never overwrite
    with os.fdopen(fd, "w") as f:
        f.write(json.dumps(record, indent=2, sort_keys=True) + "\n")
    print(json.dumps({m: p["day"] for m, p in record["pilots"].items()}, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
