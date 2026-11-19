"""GS-02 ingestion: verified, restartable download of the published daily AIS files.

Every file lands atomically (`.part` -> final) with a recorded manifest entry: URL, server
size/ETag, local SHA-256, byte count and status. A truncated or mismatched download is never
renamed into place and never marked complete.

Guard rail (AGENT_RULES rule 8): the total planned bytes must stay under an explicit budget.
Pulling the full year needs `--budget-gib` raised deliberately, after the capacity gate.
"""
from __future__ import annotations

import calendar
import datetime
import re
import hashlib
import json
import pathlib
import shutil
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, asdict

BASE_URL = "https://noaaocm.blob.core.windows.net/ais/csv2/csv2024/"
USER_AGENT = "ghost-ships-ingest/0.1 (CS-GY 6513 coursework)"
CHUNK = 1 << 20


def file_name(date: str) -> str:
    if not isinstance(date, str) or not re.fullmatch(r"2024-\d{2}-\d{2}", date):
        raise ValueError("date must be a literal YYYY-MM-DD in 2024")
    datetime.date.fromisoformat(date)
    return f"ais-{date}.csv.zst"


def year_dates(year: int = 2024) -> list[str]:
    return [f"{year}-{m:02d}-{d:02d}"
            for m in range(1, 13)
            for d in range(1, calendar.monthrange(year, m)[1] + 1)]


@dataclass
class Record:
    """One manifest row. `status` is the only thing downstream may trust."""
    date: str
    url: str
    path: str
    status: str                      # complete | failed | skipped-existing
    server_bytes: int | None = None
    local_bytes: int | None = None
    sha256: str | None = None
    etag: str | None = None
    attempts: int = 0
    error: str | None = None
    finished_at: str | None = None


def sha256_of(path: pathlib.Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for block in iter(lambda: fh.read(CHUNK), b""):
            h.update(block)
    return h.hexdigest()


def head(url: str, opener=urllib.request.urlopen) -> dict:
    req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": USER_AGENT})
    with opener(req, timeout=60) as resp:
        length = resp.headers.get("Content-Length")
        return {"server_bytes": int(length) if length is not None else None,
                "etag": resp.headers.get("ETag"),
                "accept_ranges": resp.headers.get("Accept-Ranges")}


def plan(dates: list[str], budget_gib: float, opener=urllib.request.urlopen) -> dict:
    """Size the request before touching disk. Raises if it exceeds the budget."""
    sizes, errors = {}, {}
    for date in dates:
        url = BASE_URL + file_name(date)
        try:
            sizes[date] = head(url, opener)["server_bytes"]
        except Exception as exc:  # network/HTTP problems are reported, never guessed
            errors[date] = str(exc)
    if errors or any(v is None or v <= 0 for v in sizes.values()):
        raise ValueError("budget cannot be verified: failed HEAD or unknown source size")
    if budget_gib <= 0:
        raise ValueError("budget must be positive")
    total = sum(v for v in sizes.values() if v)
    budget = int(budget_gib * (1 << 30))
    if total > budget:
        raise ValueError(
            f"planned {total / 2**30:.2f} GiB exceeds the {budget_gib} GiB budget for "
            f"{len(sizes)} day(s); raise --budget-gib only after the capacity gate (GS-13)")
    return {"dates": dates, "sizes": sizes, "errors": errors, "total_bytes": total,
            "budget_bytes": budget}


def _download_once(url: str, part: pathlib.Path, opener) -> int:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with opener(req, timeout=300) as resp, part.open("wb") as out:
        shutil.copyfileobj(resp, out, CHUNK)
    return part.stat().st_size


def fetch_one(date: str, raw_dir: pathlib.Path, *, attempts: int = 3, backoff: float = 2.0,
              opener=urllib.request.urlopen, sleep=time.sleep) -> Record:
    url = BASE_URL + file_name(date)
    final = raw_dir / file_name(date)
    part = final.with_suffix(final.suffix + ".part")
    rec = Record(date=date, url=url, path=str(final), status="failed")
    raw_dir.mkdir(parents=True, exist_ok=True)
    try:
        meta = head(url, opener)
        rec.server_bytes, rec.etag = meta["server_bytes"], meta["etag"]
    except Exception as exc:
        rec.error = f"HEAD failed: {exc}"
        return rec

    if final.exists():
        rec.local_bytes = final.stat().st_size
        if rec.server_bytes is None or rec.local_bytes != rec.server_bytes:
            rec.error = "existing file size differs from server; preserved unchanged"
            return rec
        rec.sha256 = sha256_of(final)
        previous = [r for r in read_manifest(raw_dir / "_manifest.jsonl")
                    if r.get("date") == date and r.get("sha256")]
        if previous and previous[-1]["sha256"] != rec.sha256:
            rec.error = "existing file checksum changed; preserved unchanged"
            return rec
        rec.status = "skipped-existing"
        rec.finished_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        return rec

    for attempt in range(1, attempts + 1):
        rec.attempts = attempt
        try:
            got = _download_once(url, part, opener)
            if rec.server_bytes is not None and got != rec.server_bytes:
                raise OSError(f"size mismatch: got {got}, server said {rec.server_bytes}")
            rec.local_bytes = got
            rec.sha256 = sha256_of(part)
            part.replace(final)               # atomic: only complete files get the real name
            rec.status = "complete"
            rec.error = None
            rec.finished_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            return rec
        except Exception as exc:
            rec.error = str(exc)
            part.unlink(missing_ok=True)      # never leave a partial file to be mistaken for data
            if attempt < attempts:
                sleep(backoff ** attempt)
    return rec


def append_manifest(manifest: pathlib.Path, rec: Record) -> None:
    manifest.parent.mkdir(parents=True, exist_ok=True)
    with manifest.open("a") as fh:
        fh.write(json.dumps(asdict(rec), sort_keys=True) + "\n")


def read_manifest(manifest: pathlib.Path) -> list[dict]:
    if not manifest.exists():
        return []
    return [json.loads(line) for line in manifest.read_text().splitlines() if line.strip()]


def reconcile(expected: list[str], manifest_rows: list[dict]) -> dict:
    """Which expected days are actually, verifiably present."""
    good = {r["date"] for r in manifest_rows
            if r["status"] in {"complete", "skipped-existing"} and r.get("sha256")}
    failed = {r["date"] for r in manifest_rows if r["status"] == "failed"} - good
    return {"expected": len(expected), "complete": sorted(good),
            "failed": sorted(failed), "missing": sorted(set(expected) - good - failed),
            "is_complete": set(expected) == good}
