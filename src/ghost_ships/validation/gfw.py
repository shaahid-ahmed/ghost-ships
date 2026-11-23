"""GFW access contract; the old proximity-only matcher was scientifically invalid.

Implementation is GS-10: versioned comparable population, time-valid identity
mapping, interval overlap, one-to-one assignment, and separate denominators.
Agreement with algorithmic events must not be called precision or ground truth.
"""
from __future__ import annotations

import json
import os
import subprocess
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[3]
ENV_PATH = PROJECT_ROOT / ".env"
RAW_DIR = PROJECT_ROOT / "data" / "raw"
OUT_DIR = PROJECT_ROOT / "data" / "gfw_probe"   # data/ is gitignored

load_dotenv(dotenv_path=ENV_PATH, override=True)

BASE_URL = "https://gateway.api.globalfishingwatch.org"
USER_AGENT = "ghost-ships-gs04-probe/0.1 (NYU CS-GY 6513; your-netid@nyu.edu)"
US_EEZ_IDS = {"8456", "8453"}




def gfw_token() -> str | None:
    """Return the token, or None if it is missing (missing token = BLOCKED)."""
    return os.getenv("GFW_TOKEN") or None


def get_gfw_events(token, datasets, vessels=None, start_date=None, end_date=None,
                   limit=10, offset=0):

    params = [("limit", limit), ("offset", offset)]
    for i, dataset in enumerate(datasets):
        params.append((f"datasets[{i}]", dataset))
    for i, vessel in enumerate(vessels or []):
        params.append((f"vessels[{i}]", vessel))
    if start_date:
        params.append(("start-date", start_date))
    if end_date:
        params.append(("end-date", end_date))

    req = urllib.request.Request(
        f"{BASE_URL}/v3/events?{urllib.parse.urlencode(params)}",
        headers={"Authorization": f"Bearer {token}",
                 "Accept": "application/json",
                 "User-Agent": USER_AGENT},
        method="GET",
    )
    try:
        with urllib.request.urlopen(req) as response:
            return json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"GFW API Error {e.code}: {e.read().decode('utf-8')}") from e


def fetch_all(token, dataset: str, start: str, end: str,
              page_size: int = 100, max_pages: int = 50) -> tuple[list[dict], Any, int]:

    entries, offset, pages, data = [], 0, 0, {}
    while offset is not None and pages < max_pages:
        data = get_gfw_events(token, datasets=[dataset], start_date=start, end_date=end,
                              limit=page_size, offset=offset)
        entries.extend(data.get("entries", []))
        offset = data.get("nextOffset")          # None when there are no more pages
        pages += 1
    return entries, data.get("total"), pages


def in_us_waters(event: dict) -> bool:
    eez_ids = (event.get("regions") or {}).get("eez") or []
    return any(str(r) in US_EEZ_IDS for r in eez_ids)



def count_mmsis_in_noaa(mmsis: set[str], dates: list[str]) -> dict[str, dict[str, int]]:
    counts = {m: {} for m in mmsis}
    for date in dates:
        f = RAW_DIR / f"ais-{date}.csv.zst"
        if not f.exists():
            print(f"missing NOAA file: {f.name} (download it with scripts/ingest.py)")
            continue
        per_file = dict.fromkeys(mmsis, 0)
        with subprocess.Popen(["zstd", "-dc", str(f)], stdout=subprocess.PIPE,
                              text=True, encoding="utf-8") as proc:
            for line in proc.stdout:
                mmsi = line.split(",", 1)[0]      # MMSI is the first column
                if mmsi in per_file:
                    per_file[mmsi] += 1
        if proc.returncode != 0:
            raise RuntimeError(f"zstd failed on {f.name} (exit {proc.returncode})")
        for m, n in per_file.items():
            counts[m][date] = n
    return counts


def agreement(ours: list[dict], gfw: list[dict], **options) -> dict:
    """Fail closed until the identity-aware evaluation contract is implemented."""
    raise NotImplementedError(
        "GS-10: implement identity-first, interval-aware, one-to-one GFW matching; "
        "proximity alone cannot establish agreement. See PLAN.md section 7."
    )


def main():
    token = gfw_token()
    if not token:
        print("BLOCKED: GFW_TOKEN is not set")
        return

    dataset = "public-global-gaps-events:latest"
    dates = ["2024-01-01", "2024-01-02", "2024-01-03"]
    entries, total, pages = fetch_all(token, dataset, "2024-01-01", "2024-01-04")  # end exclusive
    us_events = [e for e in entries if in_us_waters(e)]

    print(f"total={total} fetched={len(entries)} unique_ids={len({e['id'] for e in entries})} "
          f"pages={pages} us_waters={len(us_events)}")

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUT_DIR / "us_gap_events.json").write_text(json.dumps(us_events, indent=2))

    mmsis = {str(e["vessel"]["ssvid"]) for e in us_events
             if (e.get("vessel") or {}).get("ssvid")}
    if not mmsis:
        print("No US-water events with an MMSI to check.")
        return
    counts = count_mmsis_in_noaa(mmsis, dates)
    found = [m for m, c in counts.items() if sum(c.values()) > 0]
    for m, c in sorted(counts.items()):
        print(m, c)
    print(f"MMSI linking: {len(found)} of {len(mmsis)} GFW MMSIs found in NOAA files")


if __name__ == "__main__":
    main()