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

if __name__ == "__main__":
    unittest.main()
