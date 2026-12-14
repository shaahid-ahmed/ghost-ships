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
import fcntl
import re
import hashlib
import json
import math
import os
import pathlib
import time
import urllib.request
from dataclasses import dataclass, asdict
from ghost_ships.ingest.validation import validate_file, ValidationError

BASE_URL = "https://noaaocm.blob.core.windows.net/ais/csv2/csv2024/"  # legacy 2024 callers
SOURCE_ROOT = "https://noaaocm.blob.core.windows.net/ais/csv2/"
USER_AGENT = "ghost-ships-ingest/0.1 (CS-GY 6513 coursework)"
CHUNK = 1 << 20


def file_name(date: str) -> str:
    if not isinstance(date, str) or not re.fullmatch(r"(?:2023|2024)-\d{2}-\d{2}", date):
        raise ValueError("date must be a literal YYYY-MM-DD in 2024 or Dec 4–31 2023")
    datetime.date.fromisoformat(date)
    if date.startswith("2023-") and not "2023-12-04" <= date <= "2023-12-31":
        raise ValueError("only Dec 4–31 2023 is an approved cross-year baseline")
    return f"ais-{date}.csv.zst"


def file_url(date: str) -> str:
    """Canonical publisher URL for a validated 2024 day or January baseline day."""
    name = file_name(date)
    return f"{SOURCE_ROOT}csv{date[:4]}/{name}"


def year_dates(year: int = 2024) -> list[str]:
    if year != 2024:
        raise ValueError("only the published 2024 release is supported")
    return [f"{year}-{m:02d}-{d:02d}"
            for m in range(1, 13)
            for d in range(1, calendar.monthrange(year, m)[1] + 1)]


@dataclass
class Record:
    """One historical outcome. Reconcile the latest row against current disk."""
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
    validation: dict | None = None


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
        if length is None or not re.fullmatch(r"[0-9]+", length) or int(length) <= 0:
            raise ValueError("HEAD has unknown or nonpositive source size")
        etag = resp.headers.get("ETag")
        # This provider actually returns bare Azure 0xHEX ETags. Preserve that
        # literal for If-Match and manifest comparison; never add/remove quotes.
        if etag is None or not re.fullmatch(r'(?:"[^"\r\n]*"|0x[0-9A-Fa-f]+)', etag):
            raise ValueError("HEAD requires a strong ETag for conditional whole-file GET")
        return {"server_bytes": int(length),
                "etag": etag,
                "accept_ranges": resp.headers.get("Accept-Ranges")}


def plan(dates: list[str], budget_gib: float, opener=urllib.request.urlopen) -> dict:
    """Size the request before touching disk. Raises if it exceeds the budget."""
    if not math.isfinite(budget_gib) or budget_gib <= 0:
        raise ValueError("budget must be positive and finite")
    if not dates or len(set(dates)) != len(dates):
        raise ValueError("request must contain distinct dates")
    for date in dates:
        file_name(date)
    sizes, errors, metadata = {}, {}, {}
    for date in dates:
        url = file_url(date)
        try:
            metadata[date] = head(url, opener)
            sizes[date] = metadata[date]["server_bytes"]
        except Exception as exc:  # network/HTTP problems are reported, never guessed
            errors[date] = str(exc)
    if errors or any(v is None or v <= 0 for v in sizes.values()):
        raise ValueError("budget cannot be verified: failed HEAD or unknown source size")

    total = sum(v for v in sizes.values() if v)
    budget = int(budget_gib * (1 << 30))
    if total > budget:
        raise ValueError(
            f"planned {total / 2**30:.2f} GiB exceeds the {budget_gib} GiB budget for "
            f"{len(sizes)} day(s); raise --budget-gib only after the capacity gate (GS-13)")
    return {"dates": dates, "sizes": sizes, "errors": errors, "total_bytes": total,
            "budget_bytes": budget, "metadata": metadata}


def _download_once(url: str, part: pathlib.Path, opener, meta: dict) -> int:
    headers = {"User-Agent": USER_AGENT}
    if meta["etag"]:
        headers["If-Match"] = meta["etag"]
    req = urllib.request.Request(url, headers=headers)
    with opener(req, timeout=300) as resp:
        if resp.status != 200:
            raise OSError("whole-file GET requires HTTP 200, never partial/range responses")
        length = resp.headers.get("Content-Length")
        if (length is None or int(length) != meta["server_bytes"] or
                resp.headers.get("ETag") != meta["etag"]):
            raise OSError("source identity changed between HEAD and GET (length/ETag)")
        with part.open("wb") as out:
            got = 0
            while True:
                block = resp.read(min(CHUNK, meta["server_bytes"] - got + 1))
                if not block:
                    break
                got += len(block)
                if got > meta["server_bytes"]:
                    raise OSError("size mismatch: body exceeds verified HEAD byte limit")
                out.write(block)
            out.flush()
            os.fsync(out.fileno())
    return part.stat().st_size


def fetch_one(date: str, raw_dir: pathlib.Path, *, attempts: int = 3, backoff: float = 2.0,
              opener=urllib.request.urlopen, sleep=time.sleep, expected_meta: dict | None = None) -> Record:
    name = file_name(date)
    if type(attempts) is not int or attempts <= 0:
        raise ValueError("attempts must be a positive integer")
    raw_dir = pathlib.Path(raw_dir).resolve()
    raw_dir.mkdir(parents=True, exist_ok=True)
    with (raw_dir / (name + ".lock")).open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return Record(date, file_url(date), str(raw_dir / name), "failed",
                          error="per-file writer lock is held; retry after the active writer finishes")
        try:
            rec = _fetch_one_locked(date, raw_dir, attempts=attempts, backoff=backoff,
                                    opener=opener, sleep=sleep, expected_meta=expected_meta)
            rec.finished_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            append_manifest(raw_dir / "_manifest.jsonl", rec)
            return rec
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def _fetch_one_locked(date: str, raw_dir: pathlib.Path, *, attempts: int, backoff: float,
                      opener, sleep, expected_meta: dict | None) -> Record:
    url = file_url(date)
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

    if expected_meta is not None and any(meta[k] != expected_meta[k] for k in ("etag", "server_bytes")):
        rec.error = "source identity differs from planned HEAD; re-plan within the byte budget"
        return rec
    previous = [r for r in read_manifest(raw_dir / "_manifest.jsonl")
                if r.get("date") == date and r.get("sha256") and
                r.get("status") in {"complete", "skipped-existing"}]
    if previous and previous[-1].get("etag") != rec.etag:
        rec.error = "source ETag changed from prior complete record; existing evidence preserved"
        return rec
    if part.exists() or part.is_symlink():
        rec.error = "orphan .part preserved; no HTTP resume is attempted; inspect it before retrying"
        return rec
    if final.exists():
        rec.local_bytes = final.stat().st_size
        if rec.server_bytes is None or rec.local_bytes != rec.server_bytes:
            rec.error = "existing file size differs from server; preserved unchanged"
            return rec
        rec.sha256 = sha256_of(final)
        if previous and previous[-1]["sha256"] != rec.sha256:
            rec.error = "existing file checksum changed; preserved unchanged"
            return rec
        try:
            rec.validation = validate_file(final, date)
        except ValidationError as exc:
            rec.validation, rec.error = exc.report, str(exc)
            return rec
        rec.status = "skipped-existing"
        rec.finished_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        return rec

    for attempt in range(1, attempts + 1):
        rec.attempts = attempt
        try:
            got = _download_once(url, part, opener, meta)
            if rec.server_bytes is not None and got != rec.server_bytes:
                raise OSError(f"size mismatch: got {got}, server said {rec.server_bytes}")
            rec.local_bytes = got
            rec.validation = validate_file(part, date)
            rec.sha256 = rec.validation["sha256"]
            if previous and previous[-1]["sha256"] != rec.sha256:
                raise ValueError("download checksum differs from prior complete record")
            # Atomic no-clobber publication on this local filesystem. replace()/rename()
            # could destroy a final file created by a non-cooperating writer mid-GET.
            os.link(part, final)
            part.unlink()
            rec.validation["path"] = str(final)
            rec.status = "complete"
            rec.error = None
            rec.finished_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            return rec
        except Exception as exc:
            rec.error = str(exc)
            if isinstance(exc, ValidationError):
                rec.validation = exc.report
            part.unlink(missing_ok=True)      # never leave a partial file to be mistaken for data
            if attempt < attempts:
                sleep(backoff ** attempt)
    return rec


def append_manifest(manifest: pathlib.Path, rec: Record) -> None:
    manifest.parent.mkdir(parents=True, exist_ok=True)
    with manifest.open("a") as fh:
        fcntl.flock(fh, fcntl.LOCK_EX)
        fh.write(json.dumps(asdict(rec), sort_keys=True) + "\n")
        fh.flush()
        os.fsync(fh.fileno())
        fcntl.flock(fh, fcntl.LOCK_UN)


def read_manifest(manifest: pathlib.Path) -> list[dict]:
    if not manifest.exists():
        return []
    with manifest.open() as fh:
        fcntl.flock(fh, fcntl.LOCK_SH)
        return [json.loads(line) for line in fh if line.strip()]


def reconcile(expected: list[str], manifest_rows: list[dict], *, raw_dir=None) -> dict:
    """Revalidate current disk for each requested day's *latest* manifest row.

    Unrelated dates never affect a subset. This is an offline disk reconciliation,
    not a claim that the remote object has not changed since the recorded ETag.
    """
    for date in expected:
        file_name(date)
    latest = {r["date"]: r for r in manifest_rows if r.get("date") in expected}
    good, failed, errors, validation = [], [], {}, {}
    for date in sorted(set(expected)):
        rec = latest.get(date)
        if rec is None:
            continue
        try:
            if rec.get("status") not in {"complete", "skipped-existing"}:
                raise ValueError(rec.get("error") or "latest manifest record is not complete")
            path = pathlib.Path(raw_dir) / file_name(date) if raw_dir is not None else pathlib.Path(rec["path"])
            if path.name != file_name(date):
                raise ValueError("manifest path is not the expected daily filename")
            if not rec.get("sha256") or not rec.get("local_bytes"):
                raise ValueError("manifest is missing checksum or positive byte count")
            if path.stat().st_size != rec["local_bytes"] or rec["local_bytes"] != rec.get("server_bytes"):
                raise ValueError("current disk/server/manifest byte counts differ")
            if sha256_of(path) != rec["sha256"]:
                raise ValueError("current disk checksum differs from recorded checksum")
            validation[date] = validate_file(path, date)
            good.append(date)
        except (OSError, ValueError, KeyError) as exc:
            failed.append(date)
            errors[date] = str(exc)
            if isinstance(exc, ValidationError):
                validation[date] = exc.report
    missing = sorted(set(expected) - set(latest))
    return {"expected": len(set(expected)), "complete": good, "failed": failed,
            "missing": missing, "errors": errors, "validation": validation,
            "is_complete": bool(expected) and not failed and not missing}
