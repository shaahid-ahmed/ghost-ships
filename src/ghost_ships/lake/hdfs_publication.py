"""Selected HDFS generation protocol (remote semantics NOT yet cluster-verified).

The injected namespace MUST be a single HDFS namespace with link-aware ``lstat``
(including dangling links), atomic same-filesystem rename (including overwrite
of a file), exclusive creation, and an inter-process, cross-host writer lock.
The ``atomic_overwrite`` flag is a backend assertion, not runtime proof. All
writers must obey the lock; uncoordinated mutation between lstat and use cannot
be excluded by this protocol. A local test double cannot establish cluster guarantees.
``verify_generation(uri, source_snapshot)`` MUST independently read back and validate *all* remote
files, counts, schemas, source binding and readiness, returning the lowercase
SHA-256 digest of its manifest bytes. It must not trust a caller's manifest alone.

Optionally (``cleanup_previous=True``) the previously selected generation directory is
deleted **after** the new pointer has been confirmed, so the disk cost of one day stays
one generation. The deletion is narrow by design: it never touches the generation just
selected, an older unselected directory, staging, or a pending-pointer artifact, and it
never follows a link. A failed deletion does not undo the selection (the swap is already
the committed act); it is reported in ``cleanup_report`` and leaves an orphan directory.
A crash between the pointer swap and the deletion leaves the same orphan, and a rerun of
the same item does not remove it. Staging, other generations and crash artifacts are
still not cleaned up.
"""
from __future__ import annotations

import json
import re
import stat
from urllib.parse import urlsplit
from uuid import uuid4

from ghost_ships.lake.distributed_day import _hdfs_root

_SHA = re.compile(r"[0-9a-f]{64}\Z")
_GENERATION = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")


def _checkpoint(name: str) -> None:
    """Injection seam for interrupted operations in synthetic tests."""


def _publication_root(uri: str) -> str:
    # urlsplit discards an empty query/fragment, but the URI is still ambiguous.
    if isinstance(uri, str) and ("?" in uri or "#" in uri):
        raise ValueError("publication URI must not contain query or fragment delimiters")
    return _hdfs_root(uri)


def _entry(fs, uri: str, mode: str) -> bool:
    """lstat each path component; a dangling link is never an absent entry."""
    if not callable(getattr(fs, "lstat", None)):
        raise ValueError("backend requires link-aware lstat")
    parsed = urlsplit(uri)
    prefix = parsed.scheme + "://" + parsed.netloc
    pieces = [piece for piece in parsed.path.split("/") if piece]
    paths = [prefix + "/"]
    for index in range(len(pieces)):
        paths.append(prefix + "/" + "/".join(pieces[:index + 1]))
    present = True
    for index, path in enumerate(paths):
        try:
            info = fs.lstat(path)
        except FileNotFoundError:
            present = False
            continue
        bits = getattr(info, "st_mode", None)
        if not isinstance(bits, int):
            raise ValueError("backend lstat must return st_mode")
        if stat.S_ISLNK(bits):
            raise ValueError("publication path contains a link")
        expected_directory = index < len(paths) - 1 or mode == "directory"
        if not (stat.S_ISDIR(bits) if expected_directory else stat.S_ISREG(bits)):
            raise ValueError("publication path has unexpected entry type")
    return present


def _locations(staged: str, root: str, generation: str) -> tuple[str, str]:
    staged, root = _publication_root(staged), _publication_root(root)
    if not isinstance(generation, str) or not _GENERATION.fullmatch(generation):
        raise ValueError("invalid generation identifier")
    a, b = urlsplit(staged), urlsplit(root)
    if a.netloc != b.netloc or a.path == b.path or a.path.startswith(b.path + "/generations/") or b.path.startswith(a.path + "/"):
        raise ValueError("staging and selected root must share authority and not overlap generations")
    if not a.path.startswith(b.path + "/staging/"):
        raise ValueError("staging must be inside the publication staging namespace")
    return staged, root


def _remove_generation(fs, root: str, name: str) -> dict:
    """Delete one generation directory without following a link; report the outcome.

    Every failure is reported, never raised: the pointer swap is already committed, and a real
    HDFS delete error arrives as py4j's ``Py4JJavaError``, which is an ``Exception`` but not an
    ``OSError``. Catching only ``(ValueError, OSError)`` would turn a cleanup failure into a
    reported failed publish while the new generation is selected.
    """
    uri = root + "/generations/" + name
    try:
        if not _entry(fs, uri, "directory"):
            return {"removed": False, "reason": "absent", "error": None}
        fs.delete_tree(uri)
        if _entry(fs, uri, "directory"):
            raise ValueError("previous generation still present after delete")
    except Exception as exc:  # noqa: BLE001 - reported, not raised (see above)
        return {"removed": False, "reason": "failed", "error": f"{type(exc).__name__}: {exc}"}
    return {"removed": True, "reason": "removed", "error": None}


def _verified(verify_generation, path: str, source_snapshot: str) -> str:
    digest = verify_generation(path, source_snapshot)
    if not isinstance(digest, str) or not _SHA.fullmatch(digest):
        raise ValueError("remote verifier did not return a SHA-256 digest")
    return digest


def read_hdfs_selected(fs, root: str, verify_generation) -> dict | None:
    """Read pointer and revalidate its immutable remote generation; never repair."""
    root = _publication_root(root)
    pointer = root + "/selected.json"
    if not _entry(fs, pointer, "file"):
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
    selected = root + "/generations/" + item["generation"]
    if not _entry(fs, selected, "directory"):
        raise ValueError("selected generation missing")
    if _verified(verify_generation, selected, item["source_snapshot"]) != item["manifest_sha256"]:
        raise ValueError("selected generation digest differs")
    return item


def publish_hdfs_snapshot(fs, staged: str, root: str, generation: str, *,
                          source_snapshot: str, verify_generation,
                          cleanup_previous: bool = False,
                          cleanup_report: dict | None = None) -> dict:
    """Select a verified generation via atomic overwrite rename, with rerun recovery.

    The caller must supply a trustworthy remote verifier and a namespace backend
    whose ``locked(root)`` serializes independent writers (including other hosts),
    with no uncoordinated mutators of the publication namespace.
    A crash after moving staging but before the pointer can resume from the fully
    verified generation. Incomplete/conflicting generations fail closed, untouched.

    ``cleanup_previous=True`` deletes the generation the previous pointer named, after
    the new pointer is confirmed, and fills ``cleanup_report`` (keys ``requested``,
    ``previous``, ``removed``, ``reason``, ``error``) so a run record can state what
    happened. A failed deletion is reported, not raised; the selection stands.
    The backend must then provide ``delete_tree(uri)``. No routine here approves quota
    or runs a cluster job.
    """
    staged, root = _locations(staged, root, generation)
    if not isinstance(source_snapshot, str) or not _SHA.fullmatch(source_snapshot):
        raise ValueError("invalid source snapshot")
    if type(cleanup_previous) is not bool:
        raise ValueError("cleanup_previous must be a boolean")
    if cleanup_report is not None and not isinstance(cleanup_report, dict):
        raise ValueError("cleanup_report must be a dict")
    report = cleanup_report if cleanup_report is not None else {}
    report.clear()
    report.update({"requested": cleanup_previous, "previous": None, "removed": False,
                   "reason": "not reached" if cleanup_previous else "not requested", "error": None})
    if (getattr(fs, "atomic_overwrite", False) is not True or
            not callable(getattr(fs, "locked", None)) or
            not callable(getattr(fs, "lstat", None))):
        raise ValueError("backend requires atomic overwrite, inter-process lock, and link-aware lstat")
    if cleanup_previous and not callable(getattr(fs, "delete_tree", None)):
        raise ValueError("backend requires delete_tree when cleanup_previous is set")
    dest = root + "/generations/" + generation
    with fs.locked(root):
        old = read_hdfs_selected(fs, root, verify_generation)
        if not _entry(fs, root + "/generations", "directory"):
            fs.mkdir_exclusive(root + "/generations")
        if _entry(fs, dest, "directory"):
            digest = _verified(verify_generation, dest, source_snapshot)
            if _entry(fs, staged, "directory") and _verified(verify_generation, staged, source_snapshot) != digest:
                raise ValueError("generation ID conflicts with staged data")
        else:
            if not _entry(fs, staged, "directory"):
                raise ValueError("staged generation missing")
            digest = _verified(verify_generation, staged, source_snapshot)
            _checkpoint("before_generation")
            fs.rename_exclusive(staged, dest)
            _checkpoint("after_generation_rename")
            if not _entry(fs, dest, "directory"):
                raise ValueError("generation missing after rename")
            if _verified(verify_generation, dest, source_snapshot) != digest:
                raise ValueError("generation changed during rename")
        item = {"generation": generation, "manifest_sha256": digest,
                "source_snapshot": source_snapshot}
        if old == item:
            report["reason"] = "already selected"
            return item
        pending = root + "/.selected.pending-" + uuid4().hex
        fs.write_exclusive(pending, (json.dumps(item, sort_keys=True, separators=(",", ":")) + "\n").encode())
        if not _entry(fs, pending, "file"):
            raise ValueError("pending pointer missing")
        if fs.read(pending) != (json.dumps(item, sort_keys=True, separators=(",", ":")) + "\n").encode():
            raise ValueError("pending pointer failed read-back")
        _checkpoint("before_pointer")
        fs.rename_replace(pending, root + "/selected.json")
        _checkpoint("after_pointer")
        if read_hdfs_selected(fs, root, verify_generation) != item:
            raise ValueError("selected pointer failed read-back")
        if old is not None:
            report["previous"] = old["generation"]
            if cleanup_previous:
                if old["generation"] == generation:
                    # The pointer changed content but kept the name: never delete the selection.
                    report.update(reason="kept: same generation", error=None)
                else:
                    report.update(_remove_generation(fs, root, old["generation"]))
        elif cleanup_previous:
            report["reason"] = "no previous selection"
        return item
