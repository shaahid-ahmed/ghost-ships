"""The one-day HDFS publication runner must not destroy a selected root on rerun."""
import importlib.util
from pathlib import Path
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "gs05_publish_silver_day.py"
spec = importlib.util.spec_from_file_location("gs05_publish_silver_day", SCRIPT)
assert spec is not None and spec.loader is not None
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class _Backend:
    def __init__(self, present):
        self.present = present
        self.lookups = []

    def exists(self, path):
        self.lookups.append(path)
        return self.present


class _Ops:
    def __init__(self):
        self.created = []

    def path(self, uri):
        return uri

    def mkdir(self, uri):
        self.created.append(uri)


class RunnerNamespaceTests(unittest.TestCase):
    def test_existing_selected_root_is_preserved_without_writes(self):
        root = "hdfs://namenode/user/owner/ghost-ships/silver-lake"
        backend, ops = _Backend(True), _Ops()
        with self.assertRaisesRegex(FileExistsError, "already exists"):
            module.create_new_root(backend, ops, root)
        self.assertEqual(backend.lookups, [root])
        self.assertEqual(ops.created, [])

    def test_fresh_root_creates_staging_only(self):
        root = "hdfs://namenode/user/owner/ghost-ships/new-lake"
        backend, ops = _Backend(False), _Ops()
        module.create_new_root(backend, ops, root)
        self.assertEqual(ops.created, [root, root + "/staging"])


if __name__ == "__main__":
    unittest.main()
