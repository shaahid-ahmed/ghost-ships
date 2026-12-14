"""Tests for the GS-14 gate-2 cleanup smoke script; a local double, not a namenode."""
import importlib.util
import os
import sys
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from threading import Lock

ROOT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT_DIR / "src"))

SCRIPT = ROOT_DIR / "scripts" / "gs13_cleanup_smoke.py"
_spec = importlib.util.spec_from_file_location("gs13_cleanup_smoke", SCRIPT)
smoke = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(smoke)

ROOT = "hdfs://namenode:8020/user/test/smoke"


class LocalNamespace:
    """Same-filesystem test double; not an HDFS implementation."""

    atomic_overwrite = True

    def __init__(self, home):
        self.home = Path(home)
        self._lock = Lock()

    @contextmanager
    def locked(self, root):
        with self._lock:
            yield

    def _path(self, uri):
        from urllib.parse import urlsplit
        return self.home / urlsplit(uri).path.lstrip("/")

    def exists(self, uri):
        return self._path(uri).exists()

    def lstat(self, uri):
        return self._path(uri).lstat()

    def read(self, uri):
        return self._path(uri).read_bytes()

    def mkdir_exclusive(self, uri):
        self._path(uri).mkdir()

    def write_exclusive(self, uri, payload):
        with self._path(uri).open("xb") as stream:
            stream.write(payload)

    def rename_exclusive(self, src, dst):
        if self.exists(dst):
            raise FileExistsError(dst)
        os.rename(self._path(src), self._path(dst))

    def rename_replace(self, src, dst):
        os.replace(self._path(src), self._path(dst))

    def delete_tree(self, uri):
        import shutil
        shutil.rmtree(self._path(uri))

    def listdir(self, uri):
        return sorted(p.name for p in self._path(uri).iterdir())



class CleanupSmokeTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.fs = LocalNamespace(temporary.name)
        self.fs._path(ROOT).parent.mkdir(parents=True)  # HDFS homes exist; the root must not

    def test_two_publishes_delete_the_first_generation_and_keep_the_second(self):
        evidence = smoke.run_smoke(self.fs, ROOT)
        self.assertEqual(evidence["status"], "passed", evidence)
        self.assertEqual(evidence["first_report"],
                         {"requested": False, "previous": None, "removed": False,
                          "reason": "not requested", "error": None})
        self.assertEqual(evidence["second_report"],
                         {"requested": True, "previous": "gen-a", "removed": True,
                          "reason": "removed", "error": None})
        self.assertEqual(self.fs.listdir(ROOT + "/generations"), ["gen-b"])
        self.assertEqual(self.fs.listdir(ROOT + "/staging"), [])

    def test_bare_paths_are_authority_qualified(self):
        self.assertEqual(smoke.qualify("/user/me/smoke", "hdfs://nn:8020"),
                         "hdfs://nn:8020/user/me/smoke")
        self.assertEqual(smoke.qualify("hdfs:///user/me/smoke/", "hdfs://nn:8020"),
                         "hdfs://nn:8020/user/me/smoke")

    def test_an_existing_root_is_refused_before_anything_is_written(self):
        self.fs._path(ROOT).mkdir(parents=True)
        with self.assertRaises(FileExistsError):
            smoke.run_smoke(self.fs, ROOT)
        self.assertEqual(self.fs.listdir(ROOT), [])

    def test_the_verifier_requires_the_ready_marker(self):
        staged = ROOT + "/staging/gen-a"
        self.fs._path(staged).mkdir(parents=True)
        self.fs._path(staged).joinpath(smoke.PAYLOAD_NAME).write_bytes(b"x")
        verify = smoke.make_verifier(self.fs)
        with self.assertRaisesRegex(ValueError, "ready marker"):
            verify(staged, smoke.SOURCE_SNAPSHOT)
        self.fs._path(staged).joinpath(smoke.READY_NAME).write_bytes(b"ready\n")
        self.assertEqual(len(verify(staged, smoke.SOURCE_SNAPSHOT)), 64)

    def test_a_wrong_source_binding_is_refused(self):
        staged = ROOT + "/staging/gen-a"
        self.fs._path(staged).mkdir(parents=True)
        self.fs._path(staged).joinpath(smoke.READY_NAME).write_bytes(b"ready\n")
        self.fs._path(staged).joinpath(smoke.PAYLOAD_NAME).write_bytes(b"x")
        with self.assertRaisesRegex(ValueError, "source binding"):
            smoke.make_verifier(self.fs)(staged, "d" * 64)

    def test_a_failed_cleanup_still_prints_a_report_and_fails_the_run(self):
        import ghost_ships.lake.hdfs_publication as module
        from unittest.mock import patch
        original = module._remove_generation

        def boom(fs, root, name):
            return original(fs, root, name) if name != "gen-a" else {
                "removed": False, "reason": "failed", "error": "RuntimeError: denied"}

        with patch.object(module, "_remove_generation", boom):
            evidence = smoke.run_smoke(self.fs, ROOT)
        self.assertEqual(evidence["status"], "incomplete")
        self.assertEqual(evidence["cleanup_reported_removed"], False)
        self.assertTrue(self.fs.exists(ROOT + "/generations/gen-a"))  # visible orphan


if __name__ == "__main__":
    unittest.main()
