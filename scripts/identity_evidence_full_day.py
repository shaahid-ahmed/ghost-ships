#!/usr/bin/env python3
"""GS-08 full-day run over one raw NOAA day, partitioned by MMSI on local scratch disk.

    python3 scripts/identity_evidence_full_day.py --date 2024-01-01
    python3 scripts/identity_evidence_full_day.py --date 2024-01-01 --parity-prefix 200000

The archive is bound through GS-05's own staging path (``ghost_ships.lake.source`` and
``ghost_ships.lake.stage._consumed_rows``): the same already-opened file descriptor is
hashed and fed to the decoder together, so a swap of the file on disk after the GS-02
manifest check cannot slip a different archive past the digest (the fstat before and after
the read must still match the one opened descriptor). For a full-day run, the number of
rows pass 1 actually reads is also reconciled against the validated GS-02 manifest row
count; a mismatch (short read, truncation, a swapped file with the same hash length by
coincidence) fails closed with no report, not a result built on a partial day.

Pass 1 streams every row through the GS-05 row adapter into MMSI buckets (gzip CSV in a
temporary folder); the decoder must exit 0 after the whole stream is read, or nothing is
reported. Pass 2 projects and checks one bucket at a time
(``ghost_ships.detectors.identity_partitioned``), so memory is bounded by the largest
bucket, not the day. Each bucket's pass-1 content is hash-bound too, so an edit to a bucket
file that preserves its row count is still caught in pass 2.

``--parity-prefix N`` instead reads the first N rows, runs them through the in-memory path
and the partitioned path, and exits 1 unless identity, static-identity and projection
results are identical. This is a bounded sample, not a full-day run: because it stops
reading partway through the archive, it cannot reconcile a complete consumed-byte hash or
a full row count, and makes no such claim.

The archive is verified (GS-02 manifest + current file) and its decode is hash-bound as
above, but this is still a raw-file run, not a GS-05 lake publication: ``source_snapshot``
is the archive digest, and ``source_snapshot_verified`` is reported as ``false`` to mark
that distinction, not to say the archive itself is unverified. Stdout is aggregate counts
only, never MMSIs or names. ``--out`` writes the full result (with MMSIs) to a git-ignored
path.
"""
from __future__ import annotations

import argparse
import datetime
import io
import itertools
import json
import pathlib
import subprocess
import sys
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.detectors.identity_evidence import (  # noqa: E402
    check_identity_evidence, params_from_config, static_identity_report)
from ghost_ships.detectors.identity_partitioned import (  # noqa: E402
    check_partitioned, partition_records)
from ghost_ships.detectors.q1_pilot import load_thresholds  # noqa: E402
from ghost_ships.ingest.download import file_name  # noqa: E402
from ghost_ships.lake.bronze import iter_evidence  # noqa: E402
from ghost_ships.lake.source import verify_input_set  # noqa: E402
from ghost_ships.lake.stage import _consumed_rows  # noqa: E402
from ghost_ships.lake.views import project_evidence  # noqa: E402


def churn(cfg):
    return {"churn_enabled": bool(cfg.get("identity_churn_enabled", False)),
            "churn_max_identities": int(cfg.get("name_change_max_per_year", 5))}


def summarise(mode, date, digest, result, extra):
    static = result["static"]
    multi = [len(v["vessel_name"]["original_values"]) for v in static["vessels"].values()]
    return {"probe": f"gs08_{mode}", "date": date, "source_sha256": digest,
            "source_snapshot_verified": False, **extra,
            "projection_counts": result["projection_counts"],
            "identity_counts": result["identity"]["counts"],
            "params": result["identity"]["params"],
            "static_identity": {
                "mmsis": len(static["vessels"]),
                "mmsis_with_more_than_one_original_name": sum(n > 1 for n in multi),
                "churn_status": sorted({v["churn_status"] for v in static["vessels"].values()})}}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--date", default="2024-01-01")
    ap.add_argument("--raw-dir", default=str(ROOT / "data/raw"))
    ap.add_argument("--buckets", type=int, default=256)
    ap.add_argument("--max-bucket-records", type=int, default=500_000)
    ap.add_argument("--parity-prefix", type=int, metavar="N",
                    help="compare in-memory and partitioned paths on the first N rows")
    ap.add_argument("--workdir", help="scratch parent for bucket files (default: system temp)")
    ap.add_argument("--out", help="write the full result JSON (contains MMSIs) here; "
                                  "use a git-ignored path such as data/gold/")
    args = ap.parse_args(argv)
    if args.buckets < 1 or args.max_bucket_records < 1 or (
            args.parity_prefix is not None and args.parity_prefix < 1):
        ap.error("--buckets, --max-bucket-records and --parity-prefix must be positive")
    raw = pathlib.Path(args.raw_dir)
    try:
        verified = verify_input_set(raw, [args.date])
    except ValueError as e:
        print(f"BLOCKED: {e}", file=sys.stderr)
        return 2
    digest = verified["source_hashes"][args.date]
    row_count = verified["row_counts"][args.date]
    archive = raw / file_name(args.date)
    cfg = load_thresholds(ROOT / "configs/config.yaml")
    params = params_from_config(cfg)
    started = time.monotonic()
    # The window is the source calendar day: rows outside it are quarantined by the adapter,
    # and records within one episode gap of midnight are flagged censored.
    day = datetime.date.fromisoformat(args.date)
    window = (f"{day.isoformat()}T00:00:00Z",
              f"{(day + datetime.timedelta(days=1)).isoformat()}T00:00:00Z")
    common = dict(n_buckets=args.buckets, params=params, source_date=args.date,
                  source_sha256=digest, source_file=archive.name, source_snapshot=digest,
                  max_bucket_records=args.max_bucket_records, window=window, **churn(cfg))

    with tempfile.TemporaryDirectory(prefix="gs08-", dir=args.workdir) as tmp:
        if args.parity_prefix is not None:
            # A bounded sample: stop partway through the archive on purpose, so this
            # cannot (and does not claim to) reconcile a full consumed-byte hash or row
            # count the way the full-day path below does.
            proc = subprocess.Popen(["zstd", "-dc", str(archive)], stdout=subprocess.PIPE)
            text = io.TextIOWrapper(proc.stdout, encoding="utf-8", newline="")
            records = iter_evidence(text, source_date=args.date, source_sha256=digest)
            try:
                prefix = list(itertools.islice(records, args.parity_prefix))
            finally:
                proc.kill()
                proc.wait()
            proj = project_evidence(prefix, source_date=args.date, source_sha256=digest,
                                    source_file=archive.name, source_snapshot=digest,
                                    max_records=max(1, len(prefix)))
            single = {"identity": check_identity_evidence(proj["positions"], params,
                                                          max_records=max(1, len(prefix)),
                                                          window=window),
                      "static": static_identity_report(proj["bronze"], **churn(cfg)),
                      "projection_counts": proj["counts"]}
            part = partition_records(iter(prefix), tmp, n_buckets=args.buckets,
                                     source_date=args.date, source_sha256=digest)
            result = check_partitioned(tmp, **common)
            same = {k: single[k] == result[k] for k in ("identity", "static",
                                                        "projection_counts")}
            mode = "prefix_parity"
            extra = {"parity_prefix": args.parity_prefix, "parity_identical": same}
        else:
            # The same already-opened file descriptor is hashed and fed to the decoder
            # (ghost_ships.lake.stage._consumed_rows): a file swapped on disk after the
            # manifest check above, a decode failure, or an archive that changes mid-read
            # all raise ValueError here, before anything is reported as a result.
            try:
                part = partition_records(
                    _consumed_rows(archive, args.date, digest), tmp,
                    n_buckets=args.buckets, source_date=args.date, source_sha256=digest)
            except (ValueError, AssertionError) as e:
                print(f"BLOCKED: {e}", file=sys.stderr)
                return 2
            if part["raw"] != row_count:
                print(f"BLOCKED: rows_read {part['raw']} differs from the validated GS-02 "
                     f"manifest row count {row_count} for {args.date}", file=sys.stderr)
                return 2
            result = check_partitioned(tmp, **common)
            mode = "full_day"
            extra = {}
    extra.update(rows_read=part["raw"], buckets=args.buckets,
                 max_bucket_rows=max(part["bucket_rows"]),
                 quarantine_reasons=part["quarantine_reasons"],
                 wall_seconds=round(time.monotonic() - started, 1))
    summary = summarise(mode, args.date, digest, result, extra)
    if args.out:
        out = pathlib.Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps({"summary": summary, **result}, sort_keys=True))
    print(json.dumps(summary, indent=2, sort_keys=True))
    if args.parity_prefix is not None and not all(extra["parity_identical"].values()):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
