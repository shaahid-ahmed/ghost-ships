"""Synthetic namespace tests; these do not attest to a live HDFS namenode."""
import json
import os
from contextlib import contextmanager
from threading import Lock
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

SOURCE = "a" * 64
ROOT = "hdfs://namenode:8020/user/test/lake"


class LocalAtomicNamespace:
    """Test double with same-filesystem rename, not an HDFS implementation."""
    atomic_overwrite = True

    def __init__(self, home):
        self.home = home
        self._lock = Lock()

    @contextmanager
    def locked(self, root):
        with self._lock:
            yield

    def path(self, uri):
        from urllib.parse import urlsplit
        return self.home / urlsplit(uri).path.lstrip("/")

    def exists(self, uri):
        return self.path(uri).exists()

    def lstat(self, uri):
        return self.path(uri).lstat()

    def read(self, uri):
        return self.path(uri).read_bytes()

    def mkdir_exclusive(self, uri):
        self.path(uri).mkdir()

    def write_exclusive(self, uri, payload):
        with self.path(uri).open("xb") as stream:
            stream.write(payload)

    def rename_exclusive(self, src, dst):
        if self.exists(dst):
            raise FileExistsError(dst)
        os.rename(self.path(src), self.path(dst))

    def rename_replace(self, src, dst):
        os.replace(self.path(src), self.path(dst))

    def delete_tree(self, uri):
        import shutil
        shutil.rmtree(self.path(uri))


class HdfsPublicationTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.fs = LocalAtomicNamespace(Path(temporary.name))
        self.fs.path(ROOT).mkdir(parents=True)
        self.staged = ROOT + "/staging/gen-1"
        self.fs.path(self.staged).mkdir(parents=True)
        (self.fs.path(self.staged) / "manifest.json").write_bytes(b"verified fixture")

    def verify(self, uri, source_snapshot):
        import hashlib
        if source_snapshot != SOURCE:
            raise ValueError("remote source binding differs")
        try:
            raw = self.fs.read(uri + "/manifest.json")
        except FileNotFoundError as exc:
            raise ValueError("remote manifest missing") from exc
        if raw != b"verified fixture":
            raise ValueError("remote manifest invalid")
        return hashlib.sha256(raw).hexdigest()

    def publish(self, staged=None, generation="gen-1"):
        from ghost_ships.lake.hdfs_publication import publish_hdfs_snapshot
        return publish_hdfs_snapshot(self.fs, staged or self.staged, ROOT, generation,
                                     source_snapshot=SOURCE, verify_generation=self.verify)

    def test_selects_verified_immutable_generation_and_rerun_is_idempotent(self):
        from ghost_ships.lake.hdfs_publication import read_hdfs_selected
        item = self.publish()
        self.assertEqual(item["generation"], "gen-1")
        self.assertEqual(read_hdfs_selected(self.fs, ROOT, self.verify), item)
        self.assertFalse(self.fs.exists(self.staged))
        self.assertEqual(self.publish(), item)

    def test_crash_before_pointer_keeps_old_selection_and_rerun_recovers(self):
        from ghost_ships.lake import hdfs_publication as module
        from ghost_ships.lake.hdfs_publication import read_hdfs_selected
        old = self.publish()
        staged = ROOT + "/staging/gen-2"
        self.fs.path(staged).mkdir()
        (self.fs.path(staged) / "manifest.json").write_bytes(b"verified fixture")
        with patch.object(module, "_checkpoint", side_effect=lambda name: (_ for _ in ()).throw(RuntimeError(name)) if name == "before_pointer" else None):
            with self.assertRaisesRegex(RuntimeError, "before_pointer"):
                self.publish(staged, "gen-2")
        self.assertEqual(read_hdfs_selected(self.fs, ROOT, self.verify), old)
        item = self.publish(staged, "gen-2")
        self.assertEqual(read_hdfs_selected(self.fs, ROOT, self.verify), item)

    def test_crash_after_pointer_atomically_selects_new_and_rerun_is_noop(self):
        from ghost_ships.lake import hdfs_publication as module
        from ghost_ships.lake.hdfs_publication import read_hdfs_selected
        with patch.object(module, "_checkpoint", side_effect=lambda name: (_ for _ in ()).throw(RuntimeError(name)) if name == "after_pointer" else None):
            with self.assertRaisesRegex(RuntimeError, "after_pointer"):
                self.publish()
        selected = read_hdfs_selected(self.fs, ROOT, self.verify)
        self.assertEqual(self.publish(), selected)

    def test_partial_generation_is_never_repaired_or_selected(self):
        dest = ROOT + "/generations/gen-1"
        self.fs.path(dest).mkdir(parents=True)
        with self.assertRaises(ValueError):
            self.publish()
        self.assertFalse(self.fs.exists(ROOT + "/selected.json"))

    def test_tamper_of_selected_generation_fails_closed(self):
        from ghost_ships.lake.hdfs_publication import read_hdfs_selected
        self.publish()
        (self.fs.path(ROOT + "/generations/gen-1") / "manifest.json").write_bytes(b"tampered")
        with self.assertRaises(ValueError):
            read_hdfs_selected(self.fs, ROOT, self.verify)
        with self.assertRaises(ValueError):
            self.publish()

    def test_verifier_must_confirm_source_binding_before_selection(self):
        from ghost_ships.lake.hdfs_publication import publish_hdfs_snapshot
        with self.assertRaisesRegex(ValueError, "source"):
            publish_hdfs_snapshot(self.fs, self.staged, ROOT, "gen-1",
                                  source_snapshot="b" * 64, verify_generation=self.verify)
        self.assertFalse(self.fs.exists(ROOT + "/selected.json"))

    def test_invalid_uris_and_untrusted_backend_do_not_write(self):
        from ghost_ships.lake.hdfs_publication import publish_hdfs_snapshot
        for bad in ("../other", "a/b", "%2e%2e", ".lock"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.publish(generation=bad)
        with self.assertRaises(ValueError):
            publish_hdfs_snapshot(self.fs, "hdfs://other/user/test/stage", ROOT, "gen-1",
                                  source_snapshot=SOURCE, verify_generation=self.verify)
        with self.assertRaises(ValueError):
            publish_hdfs_snapshot(self.fs, self.staged, ROOT, "gen-1",
                                  source_snapshot="bad", verify_generation=self.verify)
        self.fs.atomic_overwrite = False
        with self.assertRaises(ValueError):
            self.publish()
        self.assertFalse(self.fs.exists(ROOT + "/selected.json"))

    def test_staged_symlink_to_mutable_directory_cannot_be_selected(self):
        mutable = self.fs.path(ROOT + "/mutable")
        self.fs.path(self.staged).rename(mutable)
        self.fs.path(self.staged).symlink_to(mutable, target_is_directory=True)
        with self.assertRaisesRegex(ValueError, "link"):
            self.publish()
        self.assertFalse(self.fs.exists(ROOT + "/selected.json"))
        self.assertTrue(self.fs.path(self.staged).is_symlink())

    def test_dangling_selected_pointer_is_not_absent(self):
        from ghost_ships.lake.hdfs_publication import read_hdfs_selected
        self.fs.path(ROOT + "/selected.json").symlink_to("missing-pointer")
        with self.assertRaisesRegex(ValueError, "link"):
            read_hdfs_selected(self.fs, ROOT, self.verify)
        with self.assertRaisesRegex(ValueError, "link"):
            self.publish()

    def test_existing_generation_symlink_cannot_be_selected(self):
        mutable = self.fs.path(ROOT + "/mutable")
        mutable.mkdir()
        (mutable / "manifest.json").write_bytes(b"verified fixture")
        destination = self.fs.path(ROOT + "/generations/gen-1")
        destination.parent.mkdir()
        destination.symlink_to(mutable, target_is_directory=True)
        with self.assertRaisesRegex(ValueError, "link"):
            self.publish()
        self.assertFalse(self.fs.exists(ROOT + "/selected.json"))

    def test_staging_ancestor_symlink_cannot_be_selected(self):
        staging = self.fs.path(ROOT + "/staging")
        moved = self.fs.path(ROOT + "/mutable-staging")
        staging.rename(moved)
        staging.symlink_to(moved, target_is_directory=True)
        with self.assertRaisesRegex(ValueError, "link"):
            self.publish()
        self.assertFalse(self.fs.exists(ROOT + "/selected.json"))

    def test_backend_without_link_aware_lstat_fails_closed(self):
        with patch.object(self.fs, "lstat", None):
            with self.assertRaisesRegex(ValueError, "backend"):
                self.publish()
        self.assertFalse(self.fs.exists(ROOT + "/selected.json"))

    def test_trailing_uri_delimiters_are_rejected(self):
        from ghost_ships.lake.hdfs_publication import read_hdfs_selected
        from ghost_ships.lake.hdfs_publication import publish_hdfs_snapshot
        for suffix in ("?", "#", "?payload", "#fragment"):
            with self.subTest(suffix=suffix):
                with self.assertRaises(ValueError):
                    read_hdfs_selected(self.fs, ROOT + suffix, self.verify)
                with self.assertRaises(ValueError):
                    publish_hdfs_snapshot(self.fs, self.staged + suffix, ROOT, "gen-1",
                                          source_snapshot=SOURCE, verify_generation=self.verify)
                with self.assertRaises(ValueError):
                    publish_hdfs_snapshot(self.fs, self.staged, ROOT + suffix, "gen-1",
                                          source_snapshot=SOURCE, verify_generation=self.verify)
        self.assertFalse(self.fs.exists(ROOT + "/selected.json"))

class GenerationCleanupTests(unittest.TestCase):
    """Post-swap deletion of the previous generation (GS-14 stop gate 2, synthetic only)."""

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.fs = LocalAtomicNamespace(Path(temporary.name))
        self.fs.path(ROOT).mkdir(parents=True)
        self.staged = ROOT + "/staging/gen-1"
        self.fs.path(self.staged).mkdir(parents=True)
        (self.fs.path(self.staged) / "manifest.json").write_bytes(b"verified fixture")

    def verify(self, uri, source_snapshot):
        import hashlib
        if source_snapshot != SOURCE:
            raise ValueError("remote source binding differs")
        try:
            raw = self.fs.read(uri + "/manifest.json")
        except FileNotFoundError as exc:
            raise ValueError("remote manifest missing") from exc
        if raw != b"verified fixture":
            raise ValueError("remote manifest invalid")
        return hashlib.sha256(raw).hexdigest()

    def publish(self, generation, staged=None, **options):
        from ghost_ships.lake.hdfs_publication import publish_hdfs_snapshot
        staged = staged or ROOT + "/staging/" + generation
        if not self.fs.exists(staged):
            self.fs.path(staged).mkdir()
            (self.fs.path(staged) / "manifest.json").write_bytes(b"verified fixture")
        return publish_hdfs_snapshot(self.fs, staged, ROOT, generation,
                                     source_snapshot=SOURCE, verify_generation=self.verify,
                                     **options)

    def generations(self):
        parent = self.fs.path(ROOT + "/generations")
        return sorted(p.name for p in parent.iterdir()) if parent.exists() else []

    def test_cleanup_removes_the_previous_selected_generation_after_the_swap(self):
        from ghost_ships.lake.hdfs_publication import read_hdfs_selected
        self.publish("gen-1")
        report = {}
        item = self.publish("gen-2", cleanup_previous=True, cleanup_report=report)
        self.assertEqual(self.generations(), ["gen-2"])
        self.assertEqual(read_hdfs_selected(self.fs, ROOT, self.verify), item)
        self.assertEqual(report, {"requested": True, "previous": "gen-1", "removed": True,
                                  "reason": "removed", "error": None})

    def test_cleanup_is_off_by_default_and_reports_that(self):
        self.publish("gen-1")
        report = {}
        self.publish("gen-2", cleanup_report=report)
        self.assertEqual(self.generations(), ["gen-1", "gen-2"])
        self.assertEqual(report, {"requested": False, "previous": "gen-1", "removed": False,
                                  "reason": "not requested", "error": None})

    def test_cleanup_never_removes_older_unselected_generations(self):
        self.publish("gen-1")
        self.publish("gen-2")
        self.publish("gen-3", cleanup_previous=True)
        self.assertEqual(self.generations(), ["gen-1", "gen-3"])

    def test_failed_cleanup_does_not_undo_the_selection(self):
        from ghost_ships.lake.hdfs_publication import read_hdfs_selected
        self.publish("gen-1")
        report = {}
        with patch.object(self.fs, "delete_tree", side_effect=OSError("boom")):
            item = self.publish("gen-2", cleanup_previous=True, cleanup_report=report)
        self.assertEqual(read_hdfs_selected(self.fs, ROOT, self.verify), item)
        self.assertEqual(self.generations(), ["gen-1", "gen-2"])
        self.assertEqual((report["removed"], report["reason"]), (False, "failed"))
        self.assertIn("OSError: boom", report["error"])

    def test_backend_without_delete_tree_is_refused_before_any_selection(self):
        with patch.object(self.fs, "delete_tree", None):
            with self.assertRaisesRegex(ValueError, "delete_tree"):
                self.publish("gen-1", cleanup_previous=True)
        self.assertFalse(self.fs.exists(ROOT + "/selected.json"))
        self.assertEqual(self.generations(), [])

    def test_crash_between_pointer_and_cleanup_leaves_the_documented_orphan(self):
        from ghost_ships.lake import hdfs_publication as module
        self.publish("gen-1")
        with patch.object(module, "_checkpoint",
                          side_effect=lambda name: (_ for _ in ()).throw(RuntimeError(name))
                          if name == "after_pointer" else None):
            with self.assertRaisesRegex(RuntimeError, "after_pointer"):
                self.publish("gen-2", cleanup_previous=True)
        self.assertEqual(self.generations(), ["gen-1", "gen-2"])
        report = {}
        self.publish("gen-2", cleanup_previous=True, cleanup_report=report)
        self.assertEqual(report["reason"], "already selected")
        self.assertEqual(self.generations(), ["gen-1", "gen-2"])

    def test_a_linked_previous_generation_is_never_followed_or_deleted(self):
        from ghost_ships.lake import hdfs_publication as module
        self.publish("gen-1")
        target = self.fs.path(ROOT + "/elsewhere")
        target.mkdir()
        (target / "keep.txt").write_bytes(b"keep")
        previous = ROOT + "/generations/gen-1"
        self.fs.path(previous).rename(self.fs.path(ROOT + "/moved"))
        self.fs.path(previous).symlink_to(target, target_is_directory=True)
        with patch.object(self.fs, "delete_tree") as delete:
            report = {}
            with self.assertRaisesRegex(ValueError, "link"):
                self.publish("gen-2", cleanup_previous=True, cleanup_report=report)
            delete.assert_not_called()
        self.assertEqual((target / "keep.txt").read_bytes(), b"keep")
        self.assertEqual(module._remove_generation(self.fs, ROOT, "gen-1")["reason"], "failed")

    def test_a_java_error_from_delete_is_reported_and_not_raised(self):
        # A real HDFS failure arrives as py4j's Py4JJavaError: an Exception, not an OSError
        # (py4j.protocol.Py4JJavaError -> Py4JError -> Exception).
        from ghost_ships.lake.hdfs_publication import read_hdfs_selected
        self.publish("gen-1")
        report = {}
        with patch.object(self.fs, "delete_tree",
                          side_effect=RuntimeError("java.io.IOException: Permission denied")):
            item = self.publish("gen-2", cleanup_previous=True, cleanup_report=report)
        self.assertEqual(item["generation"], "gen-2")
        self.assertEqual(read_hdfs_selected(self.fs, ROOT, self.verify), item)
        self.assertEqual(self.generations(), ["gen-1", "gen-2"])
        self.assertEqual((report["removed"], report["reason"]), (False, "failed"))
        self.assertIn("RuntimeError: java.io.IOException: Permission denied", report["error"])

    def test_report_says_not_reached_when_the_swap_never_happened(self):
        from ghost_ships.lake import hdfs_publication as module
        self.publish("gen-1")
        staged = ROOT + "/staging/gen-2"
        self.fs.path(staged).mkdir()
        (self.fs.path(staged) / "manifest.json").write_bytes(b"verified fixture")
        report = {}
        with patch.object(module, "_checkpoint",
                          side_effect=lambda name: (_ for _ in ()).throw(RuntimeError(name))
                          if name == "before_pointer" else None):
            with self.assertRaisesRegex(RuntimeError, "before_pointer"):
                self.publish("gen-2", staged=staged, cleanup_previous=True, cleanup_report=report)
        self.assertEqual(report, {"requested": True, "previous": None, "removed": False,
                                  "reason": "not reached", "error": None})
        # The moved generation is kept for recovery; only the previous one was ever a delete target.
        self.assertEqual(self.generations(), ["gen-1", "gen-2"])

    def test_same_name_with_changed_digest_never_deletes_the_selection(self):
        # Unreachable through a real verifier (a changed digest is refused), so the guard is
        # exercised directly: a previous pointer that reuses the new generation's name.
        from ghost_ships.lake import hdfs_publication as module
        from ghost_ships.lake.hdfs_publication import read_hdfs_selected
        self.publish("gen-1")
        staged = ROOT + "/staging/gen-2"
        self.fs.path(staged).mkdir()
        (self.fs.path(staged) / "manifest.json").write_bytes(b"verified fixture")
        stale = {"generation": "gen-2", "manifest_sha256": "b" * 64, "source_snapshot": SOURCE}
        real = module.read_hdfs_selected
        calls = []

        def fake(fs, root, verify):
            calls.append(1)
            return stale if len(calls) == 1 else real(fs, root, verify)

        report = {}
        with patch.object(module, "read_hdfs_selected", side_effect=fake):
            item = self.publish("gen-2", staged=staged, cleanup_previous=True, cleanup_report=report)
        self.assertEqual(item["generation"], "gen-2")
        self.assertEqual(read_hdfs_selected(self.fs, ROOT, self.verify), item)
        self.assertEqual(self.generations(), ["gen-1", "gen-2"])
        self.assertEqual((report["removed"], report["reason"]), (False, "kept: same generation"))


if __name__ == "__main__":
    unittest.main()
