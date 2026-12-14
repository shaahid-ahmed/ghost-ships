"""GS-05 input-set identity from reconciled GS-02 daily archives (no lake writer)."""
from __future__ import annotations

import fcntl
import json
from pathlib import Path
import re

from ghost_ships.detectors.q1_pilot import source_snapshot_id
from ghost_ships.ingest.download import file_name, file_url, reconcile
from ghost_ships.ingest.validation import PARSER_VERSION, QUARANTINE_POLICY_VERSION, SCHEMA_VERSION

_SHA = re.compile(r"[0-9a-f]{64}\Z")
# Match GS-02's strong quoted or Azure bare-hex acquisition ETag policy.
_ETAG = re.compile(r'(?:"[^"\r\n]*"|0x[0-9A-Fa-f]+)\Z')


def _manifest_rows(handle) -> list[dict]:
    handle.seek(0)
    return [json.loads(line) for line in handle if line.strip()]


def _latest_for(rows: list[dict], days: list[str]) -> dict:
    return {row["date"]: row for row in rows if row.get("date") in days}


def _quarantine_policy_ok(report: dict) -> bool:
    """The validation carries the versioned structural quarantine policy and conserves rows.

    A record validated before this policy existed (only ``format_valid``, no
    structural fields) is accepted as the v1 baseline with zero quarantine: the
    old whole-day gate only ever validated clean days, so such a record has no
    wrong-width/blank rows. It is never re-interpreted as recoverable corruption.
    """
    if "quarantine_policy_version" not in report and "structural_disposition" not in report:
        return report.get("format_valid") is True and type(report.get("row_count")) is int
    if report.get("quarantine_policy_version") != QUARANTINE_POLICY_VERSION:
        return False
    sd = report.get("structural_disposition")
    if (not isinstance(sd, dict) or
            type(sd.get("bronze_candidate")) is not int or type(sd.get("quarantine")) is not int or
            sd["bronze_candidate"] < 0 or sd["quarantine"] < 0 or
            not isinstance(sd.get("by_reason"), dict)):
        return False
    reasons = sd["by_reason"]
    if (set(reasons) != {"blank_record", "wrong_field_count"} or
            any(type(v) is not int or v < 0 for v in reasons.values()) or
            sum(reasons.values()) != sd["quarantine"]):
        return False
    return sd["bronze_candidate"] + sd["quarantine"] == report.get("row_count")


def _structural_consistent(now: dict, prior: dict) -> bool:
    """Re-validation agrees with the stored disposition, allowing a legacy prior.

    A legacy prior has no ``structural_disposition``; the current re-validation
    must then be clean (zero quarantine), which is the only thing that could
    have validated before the policy. A versioned prior must match exactly.
    """
    now_sd = now.get("structural_disposition")
    prior_sd = prior.get("structural_disposition")
    if prior_sd is None:
        return isinstance(now_sd, dict) and now_sd.get("quarantine") == 0
    return now_sd == prior_sd


def verify_input_set(raw_dir: Path, days: list[str]) -> dict:
    """Revalidate compressed files and GS-02 records under a shared manifest lock.

    Returns aggregate metadata only. It does not bind arbitrary decoded row iterables
    to these files, write a lake, or prove publisher authenticity. Cooperative GS-02
    appends are excluded while validation runs; a final read catches appended records
    even from a non-cooperating writer before the lock is released.
    """
    if not days or len(set(days)) != len(days):
        raise ValueError("source set requires distinct nonempty days")
    for day in days:
        file_name(day)  # only 2024 evaluation and the approved January baseline dates
    root = Path(raw_dir)
    with (root / "_manifest.jsonl").open() as handle:
        fcntl.flock(handle, fcntl.LOCK_SH)
        try:
            manifest = _manifest_rows(handle)
            latest = _latest_for(manifest, days)
            if set(latest) != set(days):
                raise ValueError("source set has missing latest manifest records")
            for day in days:
                row = latest[day]
                name = file_name(day)
                path = root / name
                if path.is_symlink() or not path.is_file():
                    raise ValueError(f"source file is missing or is a symlink for {day}")
                target = path.resolve(strict=True)
                if (row.get("status") not in {"complete", "skipped-existing"} or
                        row.get("url") != file_url(day) or
                        not isinstance(row.get("path"), str) or
                        Path(row["path"]).resolve() != target or
                        type(row.get("local_bytes")) is not int or row["local_bytes"] <= 0 or
                        row.get("server_bytes") != row["local_bytes"] or
                        not isinstance(row.get("sha256"), str) or not _SHA.fullmatch(row["sha256"]) or
                        not isinstance(row.get("etag"), str) or not _ETAG.fullmatch(row["etag"])):
                    raise ValueError(f"latest source identity, path or ETag is invalid for {day}")
                prior = row.get("validation")
                if (not isinstance(prior, dict) or prior.get("status") != "validated" or
                        prior.get("scan_complete") is not True or
                        not _quarantine_policy_ok(prior) or
                        prior.get("decoder_returncode") != 0 or
                        not isinstance(prior.get("path"), str) or
                        Path(prior["path"]).resolve() != target or
                        prior.get("sha256") != row["sha256"] or
                        prior.get("local_bytes") != row["local_bytes"] or
                        prior.get("schema_version") != SCHEMA_VERSION or
                        prior.get("parser_version") != PARSER_VERSION or
                        type(prior.get("row_count")) is not int or prior["row_count"] < 1):
                    raise ValueError(f"prior full-day validation or path is inconsistent for {day}")
            audit = reconcile(days, manifest, raw_dir=root)
            if not audit["is_complete"] or set(audit["complete"]) != set(days):
                raise ValueError(f"current source files did not reconcile: {audit['errors']}")
            hashes, counts = {}, {}
            for day in sorted(days):
                now = audit["validation"][day]
                prior = latest[day]["validation"]
                if (now.get("status") != "validated" or
                        now.get("sha256") != latest[day]["sha256"] or
                        now.get("row_count") != prior["row_count"] or
                        now.get("schema_version") != SCHEMA_VERSION or
                        now.get("parser_version") != PARSER_VERSION or
                        not _quarantine_policy_ok(now) or
                        not _structural_consistent(now, prior) or
                        now.get("decoder_returncode") != 0):
                    raise ValueError(f"current full-day validation differs from ingest for {day}")
                hashes[day] = now["sha256"]
                counts[day] = now["row_count"]
            if _latest_for(_manifest_rows(handle), days) != latest:
                raise ValueError("manifest changed during input-set validation")
            return {"source_snapshot": source_snapshot_id(hashes), "source_hashes": hashes,
                    "row_counts": counts, "total_rows": sum(counts.values()),
                    "quarantine_policy_version": QUARANTINE_POLICY_VERSION}
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)
