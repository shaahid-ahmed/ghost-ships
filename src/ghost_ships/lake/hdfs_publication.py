"""Selected HDFS generation protocol (remote semantics NOT yet cluster-verified).

The injected namespace MUST be a single HDFS namespace with atomic same-filesystem
rename (including overwrite of a file), exclusive creation, and an inter-process
writer lock. A local test double cannot establish those cluster guarantees.
``verify_generation(uri, source_snapshot)`` MUST independently read back and validate *all* remote
files, counts, schemas, source binding and readiness, returning the lowercase
SHA-256 digest of its manifest bytes. It must not trust a caller's manifest alone.
No cleanup of staging, generations, previous pointers or crash artifacts is done.
"""
from __future__ import annotations

import json
import re
from urllib.parse import urlsplit
from uuid import uuid4

from ghost_ships.lake.distributed_day import _hdfs_root

_SHA = re.compile(r"[0-9a-f]{64}\Z")
_GENERATION = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")


def _checkpoint(name: str) -> None:
    """Injection seam for interrupted operations in synthetic tests."""


def _locations(staged: str, root: str, generation: str) -> tuple[str, str]:
    staged, root = _hdfs_root(staged), _hdfs_root(root)
    if not isinstance(generation, str) or not _GENERATION.fullmatch(generation):
        raise ValueError("invalid generation identifier")
    a, b = urlsplit(staged), urlsplit(root)
    if a.netloc != b.netloc or a.path == b.path or a.path.startswith(b.path + "/generations/") or b.path.startswith(a.path + "/"):
        raise ValueError("staging and selected root must share authority and not overlap generations")
    if not a.path.startswith(b.path + "/staging/"):
        raise ValueError("staging must be inside the publication staging namespace")
    return staged, root


def _verified(verify_generation, path: str, source_snapshot: str) -> str:
    digest = verify_generation(path, source_snapshot)
    if not isinstance(digest, str) or not _SHA.fullmatch(digest):
        raise ValueError("remote verifier did not return a SHA-256 digest")
    return digest


def read_hdfs_selected(fs, root: str, verify_generation) -> dict | None:
    """Read pointer and revalidate its immutable remote generation; never repair."""
    root = _hdfs_root(root)
    pointer = root + "/selected.json"
    if not fs.exists(pointer):
        return None
    try:
        item = json.loads(fs.read(pointer))
    except (ValueError, UnicodeError) as exc:
        raise ValueError("invalid selected pointer") from exc
    if (not isinstance(item, dict) or set(item) != {"generation", "manifest_sha256", "source_snapshot"} or
            not isinstance(item["generation"], str) or not _GENERATION.fullmatch(item["generation"]) or
            not isinstance(item["source_snapshot"], str) or not _SHA.fullmatch(item["source_snapshot"]) or
            not isinstance(item["manifest_sha256"], str) or not _SHA.fullmatch(item["manifest_sha256"])):
        raise ValueError("selected pointer contract invalid")
    if _verified(verify_generation, root + "/generations/" + item["generation"], item["source_snapshot"]) != item["manifest_sha256"]:
        raise ValueError("selected generation digest differs")
    return item


def publish_hdfs_snapshot(fs, staged: str, root: str, generation: str, *,
                          source_snapshot: str, verify_generation) -> dict:
    """Select a verified generation via atomic overwrite rename, with rerun recovery.

    The caller must supply a trustworthy remote verifier and a namespace backend
    whose ``locked(root)`` serializes independent writers (including other hosts).
    A crash after moving staging but before the pointer can resume from the fully
    verified generation. Incomplete/conflicting generations fail closed, untouched.
    No routine here approves quota or runs a cluster job.
    """
    staged, root = _locations(staged, root, generation)
    if not isinstance(source_snapshot, str) or not _SHA.fullmatch(source_snapshot):
        raise ValueError("invalid source snapshot")
    if getattr(fs, "atomic_overwrite", False) is not True or not callable(getattr(fs, "locked", None)):
        raise ValueError("backend requires atomic overwrite and inter-process lock")
    dest = root + "/generations/" + generation
    with fs.locked(root):
        old = read_hdfs_selected(fs, root, verify_generation)
        if not fs.exists(root + "/generations"):
            fs.mkdir_exclusive(root + "/generations")
        if fs.exists(dest):
            digest = _verified(verify_generation, dest, source_snapshot)
            if fs.exists(staged) and _verified(verify_generation, staged, source_snapshot) != digest:
                raise ValueError("generation ID conflicts with staged data")
        else:
            digest = _verified(verify_generation, staged, source_snapshot)
            _checkpoint("before_generation")
            fs.rename_exclusive(staged, dest)
            _checkpoint("after_generation_rename")
            if _verified(verify_generation, dest, source_snapshot) != digest:
                raise ValueError("generation changed during rename")
        item = {"generation": generation, "manifest_sha256": digest,
                "source_snapshot": source_snapshot}
        if old == item:
            return item
        pending = root + "/.selected.pending-" + uuid4().hex
        fs.write_exclusive(pending, (json.dumps(item, sort_keys=True, separators=(",", ":")) + "\n").encode())
        if fs.read(pending) != (json.dumps(item, sort_keys=True, separators=(",", ":")) + "\n").encode():
            raise ValueError("pending pointer failed read-back")
        _checkpoint("before_pointer")
        fs.rename_replace(pending, root + "/selected.json")
        _checkpoint("after_pointer")
        if read_hdfs_selected(fs, root, verify_generation) != item:
            raise ValueError("selected pointer failed read-back")
        return item
