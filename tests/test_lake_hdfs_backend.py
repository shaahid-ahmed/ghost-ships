"""Targeted tests for the real HDFS backend adapter (ghost_ships.lake.hdfs_backend).

These run the ACTUAL publication protocol (ghost_ships.lake.hdfs_publication)
through ``HdfsBackend`` wired to an in-process ``_Ops`` emulation backed by a
local temp directory with real OS symlinks. This proves the adapter wiring and
the link-aware / exclusive-create / atomic-overwrite / lock SEMANTICS the
protocol depends on. It is NOT an attestation of live HDFS namenode behaviour;
only the on-cluster check (scripts/gs05_hdfs_backend_cluster_check.py) proves
that. The emulation deliberately mirrors the Hadoop FileContext surface the real
_Py4jOps uses (exclusive create -> FileExistsError, link-aware lstat, overwrite
vs non-overwrite rename, FileNotFoundError on absent paths).
"""
import hashlib
import os
import sys
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

SOURCE = "a" * 64
ROOT = "hdfs://namenode:8020/user/test/lake"
FIXTURE = b"verified fixture"


class LocalOps:
    """In-process ``_Ops`` emulation: local FS + real symlinks, link-aware.

    Mirrors ghost_ships.lake.hdfs_backend._Py4jOps's contract exactly so the
    backend adapter is exercised unchanged. Not an HDFS implementation.
    """

    def __init__(self, home: Path):
        self._home = home

    def path(self, uri):
        return self._home / urlsplit(uri).path.lstrip("/")

    def link_status(self, path: Path) -> str:
        st = os.lstat(path)  # link-aware: never follows a symlink
        import stat as _stat
        if _stat.S_ISLNK(st.st_mode):
            return "link"
        if _stat.S_ISDIR(st.st_mode):
            return "dir"
        return "file"

    def read(self, path: Path) -> bytes:
        return path.read_bytes()

    def create(self, path: Path, data: bytes, *, overwrite: bool) -> None:
        mode = "wb" if overwrite else "xb"
        with open(path, mode) as stream:
            stream.write(data)

    def mkdir(self, path: Path) -> None:
        path.mkdir()  # exclusive: raises FileExistsError if present

    def rename(self, src: Path, dst: Path, *, overwrite: bool) -> None:
        if overwrite:
            os.replace(src, dst)
        else:
            if dst.exists() or dst.is_symlink():
                raise FileExistsError(str(dst))
            os.rename(src, dst)

    def delete(self, path: Path, *, recursive: bool) -> None:
        if recursive and path.is_dir():
            import shutil
            shutil.rmtree(path)
        else:
            path.unlink()

    def exists(self, path: Path) -> bool:
        return path.exists() or path.is_symlink()


class HdfsBackendAdapterTests(unittest.TestCase):
    def setUp(self):
        from ghost_ships.lake.hdfs_backend import HdfsBackend
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        self.ops = LocalOps(self.home)
        self.fs = HdfsBackend(self.ops)
        (self.home / urlsplit(ROOT).path.lstrip("/")).mkdir(parents=True)
        self.staged = ROOT + "/staging/gen-1"
        self._mkgen(self.staged)

    # helpers -----------------------------------------------------------
    def _p(self, uri):
        return self.ops.path(uri)

    def _mkgen(self, uri, payload=FIXTURE):
        self._p(uri).mkdir(parents=True)
        (self._p(uri) / "manifest.json").write_bytes(payload)

    def verify(self, uri, source_snapshot):
        if source_snapshot != SOURCE:
            raise ValueError("remote source binding differs")
        raw = self.fs.read(uri + "/manifest.json")
        if raw != FIXTURE:
            raise ValueError("remote manifest invalid")
        return hashlib.sha256(raw).hexdigest()

    def publish(self, staged=None, generation="gen-1"):
        from ghost_ships.lake.hdfs_publication import publish_hdfs_snapshot
        return publish_hdfs_snapshot(self.fs, staged or self.staged, ROOT, generation,
                                     source_snapshot=SOURCE, verify_generation=self.verify)

    # tests -------------------------------------------------------------
    def test_backend_declares_protocol_interface(self):
        from ghost_ships.lake.hdfs_backend import HdfsBackend
        self.assertIs(HdfsBackend.atomic_overwrite, True)
        for name in ("lstat", "read", "mkdir_exclusive", "write_exclusive",
                     "rename_exclusive", "rename_replace", "locked", "exists"):
            self.assertTrue(callable(getattr(self.fs, name)), name)

    def test_lstat_mode_is_link_aware(self):
        import stat as _stat
        self.assertTrue(_stat.S_ISDIR(self.fs.lstat(self.staged).st_mode))
        self.assertTrue(_stat.S_ISREG(self.fs.lstat(self.staged + "/manifest.json").st_mode))
        link = ROOT + "/alink"
        self._p(link).symlink_to(self._p(self.staged), target_is_directory=True)
        self.assertTrue(_stat.S_ISLNK(self.fs.lstat(link).st_mode))
        with self.assertRaises(FileNotFoundError):
            self.fs.lstat(ROOT + "/absent")

    def test_select_is_verified_immutable_and_rerun_idempotent(self):
        from ghost_ships.lake.hdfs_publication import read_hdfs_selected
        item = self.publish()
        self.assertEqual(item["generation"], "gen-1")
        self.assertEqual(read_hdfs_selected(self.fs, ROOT, self.verify), item)
        self.assertFalse(self.fs.exists(self.staged))  # staging consumed by rename
        self.assertEqual(self.publish(), item)  # rerun is a no-op

    def test_atomic_pointer_overwrite_replaces_selection(self):
        from ghost_ships.lake.hdfs_publication import read_hdfs_selected
        first = self.publish()
        staged2 = ROOT + "/staging/gen-2"
        self._mkgen(staged2)
        second = self.publish(staged2, "gen-2")
        self.assertNotEqual(first["generation"], second["generation"])
        self.assertEqual(read_hdfs_selected(self.fs, ROOT, self.verify), second)
        # overwrite-rename left exactly one pointer, no pending residue
        residue = [p.name for p in self._p(ROOT).iterdir() if p.name.startswith(".selected.pending")]
        self.assertEqual(residue, [])

    def test_crash_before_pointer_keeps_old_and_rerun_recovers(self):
        from ghost_ships.lake import hdfs_publication as module
        from ghost_ships.lake.hdfs_publication import read_hdfs_selected
        from unittest.mock import patch
        old = self.publish()
        staged2 = ROOT + "/staging/gen-2"
        self._mkgen(staged2)
        boom = lambda name: (_ for _ in ()).throw(RuntimeError(name)) if name == "before_pointer" else None
        with patch.object(module, "_checkpoint", side_effect=boom):
            with self.assertRaisesRegex(RuntimeError, "before_pointer"):
                self.publish(staged2, "gen-2")
        # old selection intact and not corrupt after the interrupted publish
        self.assertEqual(read_hdfs_selected(self.fs, ROOT, self.verify), old)
        recovered = self.publish(staged2, "gen-2")
        self.assertEqual(read_hdfs_selected(self.fs, ROOT, self.verify), recovered)
        self.assertEqual(recovered["generation"], "gen-2")

    def test_staged_symlink_cannot_be_selected(self):
        mutable = self._p(ROOT + "/mutable")
        self._p(self.staged).rename(mutable)
        self._p(self.staged).symlink_to(mutable, target_is_directory=True)
        with self.assertRaisesRegex(ValueError, "link"):
            self.publish()
        self.assertFalse(self.fs.exists(ROOT + "/selected.json"))
        self.assertTrue(self._p(self.staged).is_symlink())

    def test_lock_is_exclusive_mutex(self):
        with self.fs.locked(ROOT):
            self.assertTrue(self.fs.exists(ROOT + "/" + self.fs.lock_name))
            # a second acquire while held must fail (atomic exclusive-create)
            with self.assertRaises(FileExistsError):
                with self.fs.locked(ROOT):
                    pass
        # lock released on exit
        self.assertFalse(self.fs.exists(ROOT + "/" + self.fs.lock_name))

    def test_write_exclusive_rejects_existing_and_read_roundtrips(self):
        uri = ROOT + "/probe.bin"
        self.fs.write_exclusive(uri, b"hello")
        self.assertEqual(self.fs.read(uri), b"hello")
        with self.assertRaises(FileExistsError):
            self.fs.write_exclusive(uri, b"other")


if __name__ == "__main__":
    unittest.main()
