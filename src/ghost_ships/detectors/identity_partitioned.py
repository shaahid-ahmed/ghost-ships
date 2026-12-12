"""GS-08 full-day path: partition GS-05 evidence by MMSI on disk, check one bucket at a time.

The in-memory ``project_evidence`` -> ``check_identity_evidence`` path holds every row of
its input; a whole NOAA day (about 7.3M rows) does not fit a small machine that way.
Every grouping those functions use is per MMSI: GS-05 exact raw multiplicity (the raw
tuple includes ``mmsi``) and same-second conflicts, and every GS-08 path, track and
static-identity summary. Splitting bronze rows by a stable hash of the MMSI therefore
cannot change any result, and ``tests/test_identity_partitioned.py`` checks the merged
output equals one in-memory pass for several bucket counts.

Pass 1 (``partition_records``) consumes the whole adapted stream, counts quarantined rows
by reason, and writes each bronze row's physical ordinal and 17 raw strings to its bucket
(gzip CSV). The caller must confirm the decoder exited cleanly before using the buckets.
Each bucket's exact written text is hashed as it is written (salted with the declared
source date/sha256), and the digest is recorded in the pass-1 summary: an edit to a bucket
file that preserves its row count (so the count check alone would miss it) still changes
this hash. Pass 2 (``check_partitioned``) re-adapts each bucket with the same GS-05 adapter,
recomputing and checking that hash before trusting a single row, then projects the bucket,
runs the GS-08 checks and the static-identity report, and merges. Bucket files are scratch,
not a lake or a publication; ``max_bucket_records`` bounds memory per bucket and an
oversized bucket fails with no partial result.
"""
from __future__ import annotations

import csv
import gzip
import hashlib
import json
import zlib
from collections import Counter
from pathlib import Path

from ghost_ships.detectors.identity_evidence import (
    IdentityParams, check_identity_evidence, static_identity_report)
from ghost_ships.ingest.validation import HEADER
from ghost_ships.lake.bronze import adapt_row
from ghost_ships.lake.views import project_evidence

_SUMMARY = "_partition.json"
_LISTS = ("duplicates", "conflicts", "speed_edges", "isolated_jumps", "multi_track",
          "split_patterns")


def _bucket_digest(source_date: str, source_sha256: str) -> "hashlib._Hash":
    """A fresh digest salted with the declared provenance, so a bucket from a different
    source day/archive cannot be substituted even if its content happened to match."""
    d = hashlib.sha256()
    d.update(f"{source_date}\x00{source_sha256}\x00".encode("utf-8"))
    return d


class _HashingText:
    """A text-mode file wrapper that hashes every string written to it, so the summary can
    bind each bucket to the exact bytes pass 1 wrote (not just a row count)."""

    def __init__(self, fh, digest: "hashlib._Hash"):
        self._fh = fh
        self._digest = digest

    def write(self, s: str) -> int:
        self._digest.update(s.encode("utf-8"))
        return self._fh.write(s)


def bucket_of(mmsi: str, n_buckets: int) -> int:
    """Stable across runs and machines (CRC-32, not Python's salted hash)."""
    return zlib.crc32(mmsi.encode("ascii")) % n_buckets


def _bucket_path(workdir: Path, i: int) -> Path:
    return Path(workdir) / f"bucket-{i:05d}.csv.gz"


def _check_n(n_buckets) -> None:
    if type(n_buckets) is not int or n_buckets < 1:
        raise ValueError("n_buckets must be a positive integer")


def partition_records(records, workdir, *, n_buckets: int, source_date: str,
                      source_sha256: str) -> dict:
    """Pass 1: write bronze rows to MMSI buckets; count quarantine. Consumes ``records``."""
    _check_n(n_buckets)
    workdir = Path(workdir)
    workdir.mkdir(parents=True, exist_ok=True)
    if any(workdir.glob("bucket-*.csv.gz")) or (workdir / _SUMMARY).exists():
        raise ValueError(f"workdir {workdir} must be empty of bucket files")
    handles = [gzip.open(_bucket_path(workdir, i), "wt", newline="", encoding="utf-8",
                         compresslevel=1) for i in range(n_buckets)]
    digests = [_bucket_digest(source_date, source_sha256) for _ in range(n_buckets)]
    writers = [csv.writer(_HashingText(h, d)) for h, d in zip(handles, digests)]
    rows = [0] * n_buckets
    raw = 0
    reasons = Counter()
    try:
        for r in records:
            if r["source_date"] != source_date or r["source_sha256"] != source_sha256:
                raise ValueError("record provenance differs from the declared source")
            raw += 1
            if r["disposition"] == "quarantine":
                reasons[r["reason"]] += 1
                continue
            mmsi = r["raw"]["mmsi"]
            i = bucket_of(mmsi, n_buckets)
            writers[i].writerow([r["source_ordinal"], *(r["raw"][k] for k in HEADER)])
            rows[i] += 1
    finally:
        for h in handles:
            h.close()
    quarantine = sum(reasons.values())
    if raw != sum(rows) + quarantine:
        raise AssertionError("row conservation failed in partitioning")
    summary = {"source_date": source_date, "source_sha256": source_sha256,
               "n_buckets": n_buckets, "raw": raw, "bronze": sum(rows),
               "quarantine": quarantine, "quarantine_reasons": dict(sorted(reasons.items())),
               "bucket_rows": rows, "bucket_sha256": [d.hexdigest() for d in digests]}
    (workdir / _SUMMARY).write_text(json.dumps(summary, sort_keys=True))
    return summary


_HASH_CHUNK_BYTES = 1 << 20  # 1 MiB: bounded hashing memory, independent of bucket size


def _read_bucket(path: Path, *, source_date: str, source_sha256: str, limit: int,
                 expected_hash: str) -> list:
    """Re-read one bucket, first checking its exact bytes against pass 1's recorded hash,
    then parsing under a record budget that stops before an oversized bucket is held in
    memory.

    A tamper that preserves the bucket's row count (so the later length check would miss
    it) still changes this hash, because it is computed over the bucket's whole content,
    not derived from the parsed rows. Both passes are bounded independent of the bucket's
    total size: hashing reads fixed binary chunks, never the whole decompressed bucket as
    one string, and parsing reads the decompressed text line by line, raising as soon as
    ``limit`` is exceeded before any further line is pulled from the file -- a bucket many
    times larger than ``limit`` is never fully decoded or held in memory.
    """
    digest = _bucket_digest(source_date, source_sha256)
    with gzip.open(path, "rb") as fh:
        while True:
            chunk = fh.read(_HASH_CHUNK_BYTES)
            if not chunk:
                break
            digest.update(chunk)
    if digest.hexdigest() != expected_hash:
        raise ValueError(f"bucket {path.name} contents differ from pass 1 (hash mismatch)")
    out = []
    with gzip.open(path, "rt", newline="", encoding="utf-8") as fh:
        for line in csv.reader(fh):
            if len(out) >= limit:
                raise ValueError(f"bucket {path.name} exceeds max_bucket_records; "
                                 "use more buckets (no partial result)")
            if len(line) != len(HEADER) + 1:
                raise ValueError(f"bucket {path.name} row has the wrong width")
            rec = adapt_row(line[1:], source_date=source_date, source_sha256=source_sha256,
                            ordinal=int(line[0]))
            if rec["disposition"] != "bronze":
                raise ValueError(f"bucket {path.name} holds a non-bronze row")
            out.append(rec)
    return out


def check_partitioned(workdir, *, n_buckets: int, params: IdentityParams, source_date: str,
                      source_sha256: str, source_file: str, source_snapshot: str,
                      max_bucket_records: int, churn_enabled: bool,
                      churn_max_identities: int, window=None) -> dict:
    """Pass 2: per-bucket projection and checks, merged in MMSI order.

    Requires pass 1's summary in ``workdir``; every bucket's row count must match it.
    ``window`` is passed unchanged to ``check_identity_evidence`` for every bucket.
    """
    _check_n(n_buckets)
    if type(max_bucket_records) is not int or max_bucket_records < 1:
        raise ValueError("max_bucket_records must be a positive integer")
    workdir = Path(workdir)
    paths = [_bucket_path(workdir, i) for i in range(n_buckets)]
    missing = [p.name for p in paths if not p.exists()]
    if missing or not (workdir / _SUMMARY).exists():
        raise ValueError(f"missing pass-1 output {(missing + [_SUMMARY])[:3]}")
    part = json.loads((workdir / _SUMMARY).read_text())
    if (part["source_date"], part["source_sha256"], part["n_buckets"]) != (
            source_date, source_sha256, n_buckets):
        raise ValueError("pass-1 summary describes a different source or bucket count")
    if (not isinstance(part.get("bucket_sha256"), list) or
            len(part["bucket_sha256"]) != n_buckets):
        raise ValueError("pass-1 summary is missing per-bucket content hashes")
    lists = {k: [] for k in _LISTS}
    counts = Counter()
    proj_counts = Counter()
    snapshots = set()
    vessels = {}
    static_rows = 0
    first = None
    static_first = None
    for i, path in enumerate(paths):
        recs = _read_bucket(path, source_date=source_date, source_sha256=source_sha256,
                            limit=max_bucket_records, expected_hash=part["bucket_sha256"][i])
        if len(recs) != part["bucket_rows"][i]:
            raise ValueError(f"bucket {path.name} row count differs from pass-1 summary")
        if not recs:
            continue
        proj = project_evidence(recs, source_date=source_date, source_sha256=source_sha256,
                                source_file=source_file, source_snapshot=source_snapshot,
                                max_records=max_bucket_records)
        proj_counts.update(proj["counts"])
        res = check_identity_evidence(proj["positions"], params, max_records=max_bucket_records,
                                      window=window)
        static = static_identity_report(proj["bronze"], churn_enabled=churn_enabled,
                                        churn_max_identities=churn_max_identities)
        first = first or res
        static_first = static_first or static
        for k in _LISTS:
            lists[k].extend(res[k])
        counts.update(res["counts"])
        snapshots.update(res["source_snapshots"])
        vessels.update(static["vessels"])
        static_rows += static["rows"]
    for k in _LISTS:
        lists[k].sort(key=lambda rec: rec["mmsi"])  # stable: per-MMSI order is kept
    empty = check_identity_evidence([], params, max_records=1, window=window)
    template = first or empty
    # Every top-level field of the reference result is carried (detector, version, config
    # hash, window, params, limitations, ...); only lists, counts and snapshots are merged.
    identity = {**{k: v for k, v in template.items()
                   if k not in _LISTS and k not in ("counts", "source_snapshots")},
                **lists,
                "counts": {k: counts.get(k, 0) for k in empty["counts"]},
                "source_snapshots": sorted(snapshots)}
    if set(identity) != set(empty):
        raise AssertionError("merged result keys differ from the reference result")
    static_template = static_first or static_identity_report(
        [], churn_enabled=churn_enabled, churn_max_identities=churn_max_identities)
    static = {"vessels": dict(sorted(vessels.items())),
              "churn_reason": static_template["churn_reason"], "rows": static_rows,
              "limitations": static_template["limitations"]}
    q = part["quarantine"]
    if proj_counts.get("bronze", 0) != part["bronze"]:
        raise AssertionError("bronze rows differ between pass 1 and pass 2")
    projection = {"raw": part["raw"], "bronze": part["bronze"], "quarantine": q,
                  "heard_at": proj_counts.get("heard_at", 0),
                  "positions": proj_counts.get("positions", 0)}
    return {"identity": identity, "static": static, "projection_counts": projection}


__all__ = ["bucket_of", "partition_records", "check_partitioned"]
