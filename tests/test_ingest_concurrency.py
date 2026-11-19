"""Real advisory locks and process writers on isolated synthetic manifests."""
import fcntl
from pathlib import Path
import tempfile
import unittest

from ghost_ships.ingest import download as dl


class TestWriterExclusion(unittest.TestCase):
    def test_per_file_lock_excludes_second_writer_before_network(self):
        with tempfile.TemporaryDirectory() as tmp:
            raw = Path(tmp)
            lock = raw / (dl.file_name("2024-01-02") + ".lock")
            with lock.open("a") as held:
                fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
                def forbidden(req, timeout=None):
                    self.fail("a competing writer must not reach the source")
                rec = dl.fetch_one("2024-01-02", raw, opener=forbidden, attempts=1)
                self.assertEqual(rec.status, "failed")
                self.assertIn("lock", rec.error)

    def test_manifest_writer_waits_for_exclusive_manifest_lock(self):
        import multiprocessing
        import time
        with tempfile.TemporaryDirectory() as tmp:
            manifest = Path(tmp) / "_manifest.jsonl"
            rec = dl.Record("2024-01-02", "synthetic://fixture", "synthetic", "failed")
            with manifest.open("a") as held:
                fcntl.flock(held, fcntl.LOCK_EX)
                # Spawn avoids inheriting the parent's held lock descriptor.
                process = multiprocessing.get_context("spawn").Process(
                    target=dl.append_manifest, args=(manifest, rec))
                process.start()
                try:
                    time.sleep(0.3)
                    self.assertEqual(manifest.read_text(), "")
                finally:
                    fcntl.flock(held, fcntl.LOCK_UN)
                    process.join(5)
                    if process.is_alive():
                        process.terminate()
                        process.join()
                self.assertEqual(process.exitcode, 0)
            self.assertEqual(len(dl.read_manifest(manifest)), 1)
