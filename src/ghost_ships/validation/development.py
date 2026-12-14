"""Inventory bounded GS-06/07/08 development outputs without opening a holdout."""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import re


_GS08_STATUSES = {
    "duplicates": (),
    "conflicts": (),
    "speed_edges": ("exceeds_review_threshold", "clock_sensitive"),
    "isolated_jumps": ("isolated_jump",),
    "multi_track": ("persistent_multi_track_candidate", "transient_multi_track"),
    "split_patterns": ("censored_by_episode_gap",),
}
_GS08_KINDS = set(_GS08_STATUSES)


def inventory(blob, *, detector, source_snapshot, config_hash, expected_sha256, max_records,
              digest_mode="bytes"):
    """Verify exact JSONL bytes against a separately reviewed receipt's digest.

    A digest provided by the same untrusted producer is not authentication.
    GS-07 segments have no canonical event ID: their scoped content references
    are private inventory keys only, never substitutes for published IDs.
    GS-08 ``event_id`` values are GS-08-local (not the versioned GS-05 schema);
    statusless ``duplicates``/``conflicts`` records are bucketed by ``evidence_kind``
    in ``by_status``.
    """
    if detector not in {"gs06", "gs07", "gs08"} or type(max_records) is not int or max_records < 1:
        raise ValueError("Choose a supported detector and positive record cap")
    if not re.fullmatch("[0-9a-f]{64}", source_snapshot) or not re.fullmatch("(?:[0-9a-f]{16}|[0-9a-f]{64})", config_hash):
        raise ValueError("Explicit source and configuration hashes required")
    if digest_mode not in {"bytes", "gs06-canonical"} or (digest_mode == "gs06-canonical" and detector != "gs06"):
        raise ValueError("Select bytes, or the GS-06 canonical receipt digest for GS-06 only")
    rows = []
    for line in blob.decode("utf-8").splitlines():
        if line.strip():
            if len(rows) >= max_records:
                raise ValueError("Development artifact exceeds the record cap")
            rows.append(json.loads(line))
    digest = hashlib.sha256(blob).hexdigest()
    receipt_digest = digest
    if digest_mode == "gs06-canonical":
        from ghost_ships.detectors.coverage_gaps import event_sort_key
        # Match scripts/q1_yarn_parity.py::_canonical_sha after its event sorting.
        canonical = "".join(json.dumps(r, sort_keys=True, allow_nan=False)+"\n"
                            for r in sorted(rows, key=event_sort_key))
        receipt_digest = hashlib.sha256(canonical.encode()).hexdigest()
    if receipt_digest != expected_sha256:
        raise ValueError("Development artifact differs from the reviewed receipt digest")
    units, seen, statuses, coverage = [], set(), Counter(), Counter()
    for row in rows:
        if detector == "gs08":
            participants = [row.get("mmsi")]
        else:
            participants = row["participants"]
            if not isinstance(participants, list) or len(participants) != (1 if detector == "gs06" else 2) or len(set(participants)) != len(participants):
                raise ValueError("Unexpected participant set")
        if any(not isinstance(m, str) or not re.fullmatch("[0-9]{9}", m) for m in participants):
            raise ValueError("Expected nine-digit participant references")
        if detector == "gs06":
            if row["source_snapshot"] != source_snapshot or row["config_hash"] != config_hash:
                raise ValueError("Event source/configuration differs from the declared scope")
            if row["status"] not in {"final", "censored"} or row["coverage_status"] not in {"supported", "coverage_drop", "unknown"}:
                raise ValueError("Unsupported GS-06 status or coverage")
            canonical = row["event_id"]
            ref = canonical if row["status"] == "final" else row["alert_id"]
            if not isinstance(ref, str) or not ref or (row["status"] == "censored" and canonical is not None):
                raise ValueError("Missing or inconsistent GS-06 identity")
            ref = "gs06:" + ref
            coverage[row["coverage_status"]] += 1
            status_label = row["status"]
        elif detector == "gs07":
            if row["status"] not in {"candidate", "below_min_span", "unknown", "open"}:
                raise ValueError("Unsupported GS-07 status")
            canonical = None
            scoped = [source_snapshot, config_hash, row]
            ref = "gs07-artifact:" + hashlib.sha256(json.dumps(scoped, sort_keys=True, allow_nan=False).encode()).hexdigest()
            status_label = row["status"]
        else:
            kind = row.get("evidence_kind")
            if kind not in _GS08_KINDS:
                raise ValueError("Unsupported GS-08 evidence_kind")
            allowed_statuses = _GS08_STATUSES[kind]
            raw_status = row.get("status")
            if allowed_statuses:
                if raw_status not in allowed_statuses:
                    raise ValueError("Unsupported GS-08 status")
                status_label = raw_status
            else:
                if raw_status is not None:
                    raise ValueError("Unexpected status on statusless GS-08 evidence_kind")
                status_label = kind
            canonical = row.get("event_id")
            if not isinstance(canonical, str) or not canonical:
                raise ValueError("Missing GS-08 event_id")
            ref = "gs08:" + canonical
        if ref in seen:
            raise ValueError("Duplicate review reference; reconcile upstream, do not silently deduplicate")
        seen.add(ref)
        statuses[status_label] += 1
        units.append(dict(review_ref=ref, canonical_event_id=canonical,
                          fragment_group=None, evidence=row))
    return dict(status="development_inventory_not_review_sample", detector=detector,
                source_snapshot=source_snapshot, config_hash=config_hash,
                artifact_sha256=digest, receipt_sha256=receipt_digest, digest_mode=digest_mode,
                count=len(units), by_status=dict(statuses),
                by_coverage=dict(coverage), units=units)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("input", help="Private development JSONL only, not holdout data")
    p.add_argument("--detector", required=True, choices=["gs06", "gs07", "gs08"])
    p.add_argument("--digest-mode", choices=["bytes", "gs06-canonical"], default="bytes")
    for key in ("source-snapshot", "config-hash", "expected-sha256", "out"):
        p.add_argument("--"+key, required=True)
    p.add_argument("--max-records", type=int, required=True)
    p.add_argument("--max-bytes", type=int, required=True)
    a = p.parse_args(argv)
    if a.max_bytes <= 0:
        p.error("max-bytes must be positive")
    with Path(a.input).open("rb") as f:
        blob = f.read(a.max_bytes+1)
    if len(blob) > a.max_bytes:
        p.error("input exceeds byte cap")
    record = inventory(blob, detector=a.detector, source_snapshot=a.source_snapshot,
                       config_hash=a.config_hash, expected_sha256=a.expected_sha256,
                       max_records=a.max_records, digest_mode=a.digest_mode)
    encoded = json.dumps(record, sort_keys=True, allow_nan=False) + "\n"
    fd = os.open(a.out, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(encoded)
    print(json.dumps({k: record[k] for k in ("status", "count", "by_status", "by_coverage")}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
