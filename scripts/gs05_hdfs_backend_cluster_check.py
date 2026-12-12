#!/usr/bin/env python3
"""Bounded on-cluster check of the real HDFS backend (GS-05, issue #6).

Runs the ACTUAL ghost_ships.lake.hdfs_publication protocol through
ghost_ships.lake.hdfs_backend.HdfsBackend against a live Hadoop namenode, using
only tiny KB-scale files under the caller's OWN HDFS home. It proves, on real
HDFS:

  (1) atomic selected-pointer swap via same-directory overwrite rename,
  (2) crash/recovery: an interrupted publish (exception before the pointer move)
      leaves the previous selection intact and non-corrupt, and a rerun recovers,
  (3) link-aware lstat wiring, and records the honest boundary that this HDFS
      has server-side symlinks DISABLED (createSymlink -> UnsupportedOperationException),
  (4) the namenode-arbitrated exclusive-create lock (single-process: a held lock
      blocks a second acquire).

It is NOT an AIS analysis, a benchmark, or a multi-host concurrency proof. All
test paths are removed at the end. Submit only inside the approved allocation:

  spark-submit --master "local[1]" --deploy-mode client \
    gs05_hdfs_backend_cluster_check.py --base hdfs:///user/<you>/ghost-ships/hdfs-backend-test
"""
import argparse
import json
import sys
from uuid import uuid4

FIXTURE = b"gs05 tiny verified fixture\n"
SOURCE = "a" * 64


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--src", required=True, help="path to the repo src/ dir on the cluster")
    parser.add_argument("--base", required=True,
                        help="hdfs:// base dir under the caller's own home for throwaway test data")
    parser.add_argument("--authority", required=True,
                        help="fully-qualified authority, e.g. hdfs://nyu-dataproc-m")
    args = parser.parse_args()
    sys.path.insert(0, args.src)

    import hashlib
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("gs05-hdfs-backend-check").getOrCreate()
    ev = {"scope": "tiny KB-scale throwaway files under caller home; not AIS data or a benchmark"}
    backend = ops = run = None
    try:
        from ghost_ships.lake import hdfs_publication as proto
        from ghost_ships.lake.hdfs_publication import publish_hdfs_snapshot, read_hdfs_selected
        from ghost_ships.lake.hdfs_backend import HdfsBackend

        backend = HdfsBackend.from_spark(spark)
        ops = backend._ops
        # qualify base into an absolute hdfs:// URI that passes the protocol's root validator
        base_path = args.base.split("://", 1)[-1].split("/", 1)[-1]
        run = args.authority + "/" + base_path.rstrip("/") + "/run-" + uuid4().hex
        root = run + "/lake"
        ev["root"] = root

        def mkgen(uri, payload=FIXTURE):
            ops.mkdir(ops.path(uri))
            backend.write_exclusive(uri + "/manifest.json", payload)

        def verify(uri, source_snapshot):
            if source_snapshot != SOURCE:
                raise ValueError("remote source binding differs")
            raw = backend.read(uri + "/manifest.json")
            if raw != FIXTURE:
                raise ValueError("remote manifest invalid")
            return hashlib.sha256(raw).hexdigest()

        def publish(staged, generation):
            return publish_hdfs_snapshot(backend, staged, root, generation,
                                         source_snapshot=SOURCE, verify_generation=verify)

        # fresh namespace
        try:
            ops.delete(ops.path(run), recursive=True)
        except Exception:
            pass
        ops.mkdir(ops.path(run))
        ops.mkdir(ops.path(root))
        ops.mkdir(ops.path(root + "/staging"))

        # --- (1) select gen-1, then atomic overwrite pointer swap to gen-2 ---
        mkgen(root + "/staging/gen-1")
        item1 = publish(root + "/staging/gen-1", "gen-1")
        ev["gen1_selected"] = read_hdfs_selected(backend, root, verify) == item1
        ptr1 = backend.read(root + "/selected.json")
        mkgen(root + "/staging/gen-2")
        item2 = publish(root + "/staging/gen-2", "gen-2")
        ptr2 = backend.read(root + "/selected.json")
        ev["pointer_overwrite_swapped"] = (
            read_hdfs_selected(backend, root, verify) == item2
            and item2["generation"] == "gen-2"
            and ptr1 != ptr2)
        # same-directory overwrite rename left no pending residue
        children = [str(s.getPath().getName()) for s in backend._ops._fc.util().listStatus(ops.path(root))]
        ev["no_pending_residue"] = not any(c.startswith(".selected.pending") for c in children)
        ev["root_children_after_swap"] = sorted(children)
        # cross-directory generation rename was all-or-nothing (staging consumed, dest whole)
        ev["cross_dir_generation_moved"] = (
            not backend.exists(root + "/staging/gen-2")
            and backend.exists(root + "/generations/gen-2/manifest.json"))

        # --- low-level explicit atomic overwrite of the pointer within its dir ---
        pend = root + "/.selected.pending-" + uuid4().hex
        backend.write_exclusive(pend, b"NEWPTR\n")
        before = backend.read(root + "/selected.json")
        backend.rename_replace(pend, root + "/selected.json")
        after = backend.read(root + "/selected.json")
        ev["low_level_overwrite_rename"] = (
            before != after and after == b"NEWPTR\n" and not backend.exists(pend))
        # restore a valid pointer for the recovery phase
        backend.rename_replace(_rewrite(backend, root, item2), root + "/selected.json")

        # --- (2) crash/recovery: interrupt before the pointer move on gen-3 ---
        mkgen(root + "/staging/gen-3")
        original = proto._checkpoint

        def boom(name):
            if name == "before_pointer":
                raise RuntimeError("simulated crash: before_pointer")
        proto._checkpoint = boom
        crashed = False
        try:
            publish(root + "/staging/gen-3", "gen-3")
        except RuntimeError as exc:
            crashed = "before_pointer" in str(exc)
        finally:
            proto._checkpoint = original
        selected_after_crash = read_hdfs_selected(backend, root, verify)
        ev["crash_raised"] = crashed
        ev["crash_kept_old_selection"] = selected_after_crash == item2
        ev["crash_left_generation_but_not_selected"] = (
            backend.exists(root + "/generations/gen-3/manifest.json")
            and selected_after_crash["generation"] == "gen-2")
        item3 = publish(root + "/staging/gen-3", "gen-3")
        ev["rerun_recovers_to_new_generation"] = (
            read_hdfs_selected(backend, root, verify) == item3 and item3["generation"] == "gen-3")

        # --- (4) exclusive-create lock is a mutex (single-process) ---
        with backend.locked(root):
            lock_present = backend.exists(root + "/" + backend.lock_name)
            try:
                with backend.locked(root):
                    pass
                second_acquire_blocked = False
            except FileExistsError:
                second_acquire_blocked = True
        lock_released = not backend.exists(root + "/" + backend.lock_name)
        ev["lock_held_then_blocks_second"] = lock_present and second_acquire_blocked
        ev["lock_released_on_exit"] = lock_released

        # --- (3) link-aware status + honest symlink boundary on this HDFS ---
        ev["lstat_dir_kind"] = ops.link_status(ops.path(root + "/generations"))
        ev["lstat_file_kind"] = ops.link_status(ops.path(root + "/selected.json"))
        jvm = spark.sparkContext._jvm
        Path = jvm.org.apache.hadoop.fs.Path
        try:
            backend._ops._fc.createSymlink(Path(root + "/selected.json"),
                                            Path(root + "/would-be-link"), False)
            ev["hdfs_symlink_supported"] = True
        except Exception as exc:
            ev["hdfs_symlink_supported"] = False
            ev["hdfs_symlink_error"] = type(exc).__name__ + ": " + str(exc).splitlines()[0][:120]

        ev["status"] = "passed" if all(
            v is True for k, v in ev.items()
            if k.endswith(("_selected", "_swapped", "_residue", "_moved", "_rename",
                           "_raised", "_old_selection", "_not_selected", "_generation",
                           "_second", "_on_exit"))) else "incomplete"
    finally:
        try:
            if ops is not None and run is not None:
                ops.delete(ops.path(run), recursive=True)
                ev["cleanup_removed"] = not backend.exists(run)
        except Exception as exc:
            ev["cleanup_error"] = str(exc)[:160]
        print("GS05_HDFS_BACKEND_EVIDENCE=" + json.dumps(ev, sort_keys=True), flush=True)
        spark.stop()


def _rewrite(backend, root, item):
    """Write item as a fresh pending pointer file and return its URI."""
    import json as _json
    from uuid import uuid4 as _u
    pend = root + "/.selected.pending-" + _u().hex
    backend.write_exclusive(pend, (_json.dumps(item, sort_keys=True, separators=(",", ":")) + "\n").encode())
    return pend


if __name__ == "__main__":
    main()
