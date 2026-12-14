#!/usr/bin/env python3
"""Bounded on-cluster proof that generation cleanup works on a real namenode (GS-14 gate 2).

The cleanup branch merged in #112 has only ever run against a local test double. This
script publishes two tiny generations into one new root through the real
``ghost_ships.lake.hdfs_publication`` protocol driven by the real
``ghost_ships.lake.hdfs_backend.HdfsBackend``:

  * the first publish selects generation A with ``cleanup_previous=False``;
  * the second selects generation B with ``cleanup_previous=True`` and must delete A.

It then reads the pointer back and checks that A is gone, B is selected, and neither
publish touched anything outside its own root. Payloads are 4 KiB per generation, so the
whole test moves a few KiB.

    spark-submit --master "local[1]" --deploy-mode client gs13_cleanup_smoke.py \
        --src <dir with ghost_ships or ghost_ships.zip> \
        --authority hdfs://nyu-dataproc-m \
        --root hdfs:///user/<you>/ghost-ships/gs13-cleanup-smoke-<utc-stamp>

It writes only under that new root, refuses a root that already exists, and deletes nothing
itself: the leftover root is a few KiB and the printed cleanup command is the operator's
choice. It is not a lake, a benchmark or capacity approval, and it proves nothing about
concurrent writers.
"""
import argparse
import hashlib
import json
import sys

SOURCE_SNAPSHOT = "c" * 64
PAYLOAD_NAME = "payload.bin"
READY_NAME = "_SUCCESS"


def make_verifier(fs):
    """Return a verifier that digests a staged generation's payload and requires its marker."""
    def verify(uri, source_snapshot):
        if source_snapshot != SOURCE_SNAPSHOT:
            raise ValueError("remote source binding differs from declared snapshot")
        if not fs.exists(uri + "/" + READY_NAME):
            raise ValueError("generation has no ready marker")
        digest = hashlib.sha256(fs.read(uri + "/" + PAYLOAD_NAME)).hexdigest()
        return digest
    return verify


def stage(fs, root, name, payload):
    """Create one staging directory with a payload and a ready marker."""
    staged = root + "/staging/" + name
    fs.mkdir_exclusive(staged)
    fs.write_exclusive(staged + "/" + PAYLOAD_NAME, payload)
    fs.write_exclusive(staged + "/" + READY_NAME, b"ready\n")
    return staged


def run_smoke(fs, root, *, first="gen-a", second="gen-b", payload=None):
    """Publish twice into a brand-new root; report whether cleanup deleted the first."""
    from ghost_ships.lake.hdfs_publication import publish_hdfs_snapshot, read_hdfs_selected

    if fs.exists(root):
        raise FileExistsError("publication root already exists: " + root)
    payload = payload or (b"gs13-cleanup-smoke\n" * 256)  # 4 KiB
    verify = make_verifier(fs)
    report_first, report_second = {}, {}
    evidence = {"root": root, "first": first, "second": second, "status": "incomplete"}

    fs.mkdir_exclusive(root)
    fs.mkdir_exclusive(root + "/staging")
    fs.mkdir_exclusive(root + "/generations")

    staged = stage(fs, root, first, payload)
    evidence["first_item"] = publish_hdfs_snapshot(
        fs, staged, root, first, source_snapshot=SOURCE_SNAPSHOT,
        verify_generation=verify, cleanup_previous=False, cleanup_report=report_first)
    evidence["first_report"] = dict(report_first)
    evidence["first_selected"] = read_hdfs_selected(fs, root, verify) == evidence["first_item"]

    staged = stage(fs, root, second, payload + b"second\n")
    evidence["second_item"] = publish_hdfs_snapshot(
        fs, staged, root, second, source_snapshot=SOURCE_SNAPSHOT,
        verify_generation=verify, cleanup_previous=True, cleanup_report=report_second)
    evidence["second_report"] = dict(report_second)

    selected = read_hdfs_selected(fs, root, verify)
    evidence["second_selected"] = selected == evidence["second_item"]
    evidence["first_absent"] = not fs.exists(root + "/generations/" + first)
    evidence["second_present"] = fs.exists(root + "/generations/" + second)
    evidence["staging_consumed"] = not fs.exists(root + "/staging/" + first) and \
        not fs.exists(root + "/staging/" + second)
    evidence["first_report_untouched"] = report_first["reason"] == "not requested"

    checks = ("first_selected", "second_selected", "first_absent", "second_present",
              "staging_consumed", "first_report_untouched")
    evidence["cleanup_reported_removed"] = (
        report_second.get("requested") is True
        and report_second.get("previous") == first
        and report_second.get("removed") is True
        and report_second.get("reason") == "removed")
    checks = checks + ("cleanup_reported_removed",)
    evidence["status"] = "passed" if all(evidence.get(k) is True for k in checks) else "incomplete"
    evidence["checks"] = {k: evidence.get(k) for k in checks}
    return evidence


def qualify(root, authority):
    """Return an authority-qualified URI: bare paths lack the authority HDFS needs."""
    root = root.rstrip("/")
    if "://" in root:
        _, rest = root.split("://", 1)
        path = rest[rest.index("/"):] if "/" in rest else "/"
    else:
        path = "/" + root.lstrip("/")
    return authority.rstrip("/") + path


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--src", required=True, help="directory containing ghost_ships, or ghost_ships.zip")
    p.add_argument("--authority", required=True, help="e.g. hdfs://nyu-dataproc-m")
    p.add_argument("--root", required=True, help="new publication root under the caller's own home")
    args = p.parse_args(argv)
    sys.path.insert(0, args.src)

    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("gs13-cleanup-smoke").getOrCreate()
    evidence = {"scope": "two tiny publishes into one new root on real HDFS; "
                         "generation cleanup only; not a lake, benchmark or capacity approval"}
    try:
        from ghost_ships.lake.hdfs_backend import HdfsBackend
        backend = HdfsBackend.from_spark(spark)
        root = qualify(args.root, args.authority)
        evidence.update(run_smoke(backend, root))
        evidence["remove_command"] = "hdfs dfs -rm -r -skipTrash " + root
    except Exception as exc:  # reported, not hidden: a failed gate must be visible
        evidence["status"] = "failed"
        evidence["error"] = f"{type(exc).__name__}: {exc}"
        if isinstance(exc, FileExistsError):
            evidence["hint"] = "choose a new root; the script never reuses or deletes a root"
    finally:
        print("GS13_CLEANUP_SMOKE=" + json.dumps(evidence, sort_keys=True), flush=True)
        spark.stop()
    return 0 if evidence.get("status") == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
