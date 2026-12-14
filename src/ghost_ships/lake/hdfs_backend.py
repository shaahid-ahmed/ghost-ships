"""Real HDFS backend for the GS-05 selected-generation publication protocol.

This module provides a concrete implementation of the namespace backend that
``ghost_ships.lake.hdfs_publication`` injects. It does NOT reimplement the
protocol's selection logic; it only supplies the link-aware, atomic-rename,
exclusive-create and lock primitives the protocol requires, backed by a real
Hadoop ``FileContext`` reached through the PySpark JVM gateway.

Design
------
All raw JVM interaction is isolated behind the small ``_Ops`` surface:

    path(uri)                     -> opaque path handle
    link_status(path)             -> 'link' | 'dir' | 'file'   (lstat; never
                                     follows a symlink; raises FileNotFoundError)
    read(path)                    -> bytes                     (FileNotFoundError)
    create(path, data, overwrite) -> None   (exclusive unless overwrite; a
                                     pre-existing path without overwrite raises
                                     FileExistsError)
    mkdir(path)                   -> None   (exclusive; FileExistsError if present)
    rename(src, dst, overwrite)   -> None   (same-namespace rename; non-overwrite
                                     raises FileExistsError if dst exists)
    delete(path, recursive)       -> None
    exists(path)                  -> bool

``HdfsBackend`` layers the protocol-facing method names (``lstat``, ``read``,
``mkdir_exclusive``, ``write_exclusive``, ``rename_exclusive``,
``rename_replace``, ``locked``, ``exists`` and the ``atomic_overwrite`` flag)
on top of ``_Ops``. ``_Py4jOps`` is the real Hadoop-backed ``_Ops`` for the
cluster; tests inject an in-process ``_Ops`` emulation so the adapter logic is
exercised without a live namenode (the emulation is NOT a correctness attestation
for HDFS -- only an on-cluster run proves the real namenode semantics).

Honest boundaries (see also docs/implementation_progress.md GS-05):
* ``atomic_overwrite = True`` asserts that ``rename(..., overwrite=True)`` maps
  to a single same-filesystem HDFS metadata operation. This holds for HDFS
  within one namespace; it does NOT hold for object-store filesystems (s3a/gcs)
  that emulate rename by copy+delete. Callers must bind a real HDFS root.
* ``locked`` uses HDFS atomic exclusive-create as a namenode-arbitrated mutex.
  That primitive is real and cross-host by construction (the namenode is the
  single arbiter), but a stale lock from a crashed holder is NOT auto-reclaimed,
  and true simultaneous multi-host contention is an unproven obligation here.
* A pre-submit read-back hash proves the bytes present at read-back time; it
  does not prove the bytes a later worker consumes (no lease/immutability lock).
"""
from __future__ import annotations

import stat
from contextlib import contextmanager
from types import SimpleNamespace
from urllib.parse import urlsplit
from uuid import uuid4

_KIND_MODE = {"link": stat.S_IFLNK, "dir": stat.S_IFDIR, "file": stat.S_IFREG}


def _mode_for_kind(kind: str) -> int:
    """Map an lstat kind to a POSIX ``st_mode`` the protocol can classify."""
    try:
        return _KIND_MODE[kind] | 0o755
    except KeyError:  # pragma: no cover - defensive
        raise ValueError(f"unknown link status kind: {kind!r}")


def _looks_like_not_found(message: str) -> bool:
    """True if a JVM exception string denotes an absent path (not a link)."""
    return "FileNotFoundException" in message or "does not exist" in message


def _looks_like_already_exists(message: str) -> bool:
    return ("FileAlreadyExistsException" in message or "already exists" in message
            or "ParentNotDirectoryException" in message)


class HdfsBackend:
    """Namespace backend consumed by ``hdfs_publication`` against real HDFS.

    Construct via :meth:`from_spark` on the cluster, or pass a custom ``_Ops``
    (e.g. an in-process emulation in tests). The ``atomic_overwrite`` flag is a
    backend *assertion* the protocol checks; it does not itself prove atomicity.
    """

    atomic_overwrite = True
    #: lock filename placed directly inside the publication root.
    lock_name = ".publish.lock"

    def __init__(self, ops):
        self._ops = ops

    @classmethod
    def from_spark(cls, spark):
        """Build a real Hadoop-backed backend from an active SparkSession."""
        return cls(_Py4jOps.from_spark(spark))

    # --- protocol-facing surface -------------------------------------------
    def lstat(self, uri):
        kind = self._ops.link_status(self._ops.path(uri))
        return SimpleNamespace(st_mode=_mode_for_kind(kind))

    def read(self, uri) -> bytes:
        return bytes(self._ops.read(self._ops.path(uri)))

    def exists(self, uri) -> bool:
        return self._ops.exists(self._ops.path(uri))

    def mkdir_exclusive(self, uri) -> None:
        self._ops.mkdir(self._ops.path(uri))

    def write_exclusive(self, uri, payload: bytes) -> None:
        self._ops.create(self._ops.path(uri), bytes(payload), overwrite=False)

    def rename_exclusive(self, src, dst) -> None:
        self._ops.rename(self._ops.path(src), self._ops.path(dst), overwrite=False)

    def rename_replace(self, src, dst) -> None:
        """Atomic same-filesystem rename that overwrites an existing dst."""
        self._ops.rename(self._ops.path(src), self._ops.path(dst), overwrite=True)

    def delete_tree(self, uri) -> None:
        """Recursively delete one path; the protocol checks it is not a link first."""
        self._ops.delete(self._ops.path(uri), recursive=True)

    @contextmanager
    def locked(self, root):
        """Namenode-arbitrated mutex via atomic exclusive-create of a lock file.

        Exclusive create is atomic at the single namenode, so at most one holder
        wins regardless of host. A crashed holder leaves a stale lock that is NOT
        reclaimed here -- callers needing liveness must add lease/TTL semantics.
        """
        lock_uri = root.rstrip("/") + "/" + self.lock_name
        token = ("gs05-hdfs-backend:" + uuid4().hex + "\n").encode()
        path = self._ops.path(lock_uri)
        self._ops.create(path, token, overwrite=False)
        try:
            yield
        finally:
            try:
                self._ops.delete(path, recursive=False)
            except FileNotFoundError:
                pass


class _Py4jOps:
    """Real ``_Ops`` backed by Hadoop ``FileContext`` through the Spark JVM."""

    def __init__(self, jvm, gateway, hadoop_conf):
        self._jvm = jvm
        self._gw = gateway
        fs = jvm.org.apache.hadoop.fs
        self._Path = fs.Path
        self._CreateFlag = fs.CreateFlag
        self._Rename = fs.Options.Rename
        self._CreateOpts = fs.Options.CreateOpts
        self._EnumSet = jvm.java.util.EnumSet
        self._FsPermission = fs.permission.FsPermission
        self._IOUtils = jvm.org.apache.hadoop.io.IOUtils
        self._ByteArrayOutputStream = jvm.java.io.ByteArrayOutputStream
        self._fc = fs.FileContext.getFileContext(hadoop_conf)
        self._Py4JJavaError = _py4j_java_error()

    @classmethod
    def from_spark(cls, spark):
        sc = spark.sparkContext
        return cls(sc._jvm, sc._gateway, sc._jsc.hadoopConfiguration())

    def path(self, uri):
        return self._Path(uri)

    def link_status(self, path) -> str:
        try:
            status = self._fc.getFileLinkStatus(path)
        except self._Py4JJavaError as exc:
            if _looks_like_not_found(str(exc)):
                raise FileNotFoundError(str(path))
            raise
        if status.isSymlink():
            return "link"
        if status.isDirectory():
            return "dir"
        return "file"

    def read(self, path) -> bytes:
        try:
            stream = self._fc.open(path)
        except self._Py4JJavaError as exc:
            if _looks_like_not_found(str(exc)):
                raise FileNotFoundError(str(path))
            raise
        out = self._ByteArrayOutputStream()
        try:
            self._IOUtils.copyBytes(stream, out, 65536, False)
        finally:
            stream.close()
        return bytes(out.toByteArray())

    def create(self, path, data: bytes, *, overwrite: bool) -> None:
        if overwrite:
            flags = self._EnumSet.of(self._CreateFlag.CREATE, self._CreateFlag.OVERWRITE)
        else:
            flags = self._EnumSet.of(self._CreateFlag.CREATE)
        opts = self._gw.new_array(self._CreateOpts, 0)
        try:
            stream = self._fc.create(path, flags, opts)
        except self._Py4JJavaError as exc:
            if not overwrite and _looks_like_already_exists(str(exc)):
                raise FileExistsError(str(path))
            raise
        try:
            stream.write(bytearray(data))
        finally:
            stream.close()

    def mkdir(self, path) -> None:
        try:
            self._fc.mkdir(path, self._FsPermission.getDirDefault(), False)
        except self._Py4JJavaError as exc:
            if _looks_like_already_exists(str(exc)):
                raise FileExistsError(str(path))
            raise

    def rename(self, src, dst, *, overwrite: bool) -> None:
        if overwrite:
            options = self._gw.new_array(self._Rename, 1)
            options[0] = self._Rename.OVERWRITE
        else:
            options = self._gw.new_array(self._Rename, 0)
        try:
            self._fc.rename(src, dst, options)
        except self._Py4JJavaError as exc:
            if not overwrite and _looks_like_already_exists(str(exc)):
                raise FileExistsError(str(dst))
            if _looks_like_not_found(str(exc)):
                raise FileNotFoundError(str(src))
            raise

    def delete(self, path, *, recursive: bool) -> None:
        self._fc.delete(path, recursive)

    def exists(self, path) -> bool:
        return bool(self._fc.util().exists(path))


def _py4j_java_error():
    """Return the py4j JavaError class, or a sentinel that never matches."""
    try:
        from py4j.protocol import Py4JJavaError
        return Py4JJavaError
    except Exception:  # pragma: no cover - py4j always present with PySpark
        class _Never(Exception):
            pass
        return _Never
