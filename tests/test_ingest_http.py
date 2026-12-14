"""Actual urllib requests to a loopback-only HTTP fixture, never NOAA."""
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading
import unittest
from unittest.mock import patch

from ghost_ships.ingest import download as dl
from test_ingest_validation import csv_text, ROW


@contextmanager
def source(body, *, status=200, short_first=False):
    requests = []
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_HEAD(self):
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("ETag", '"synthetic-v1"')
            self.end_headers()

        def do_GET(self):
            requests.append(dict(self.headers))
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("ETag", '"synthetic-v1"')
            self.end_headers()
            self.wfile.write(body[:len(body)//2] if short_first and len(requests) == 1 else body)
            self.close_connection = True
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        # The canonical URL builder is now per-year; route both dates locally.
        def local_url(date):
            return f"http://127.0.0.1:{server.server_port}/" + dl.file_name(date)
        with patch.object(dl, "file_url", side_effect=local_url):
            yield requests
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@unittest.skipUnless(shutil.which("zstd"), "external integration requires zstd")
class TestLocalHTTP(unittest.TestCase):
    def setUp(self):
        self.body = subprocess.run(["zstd", "-q", "-c"], input=csv_text([ROW]).encode(),
                                   check=True, capture_output=True).stdout

    def test_partial_http_response_is_not_whole_file_success(self):
        with tempfile.TemporaryDirectory() as tmp, source(self.body, status=206):
            rec = dl.fetch_one("2024-01-02", Path(tmp), attempts=1)
            self.assertEqual(rec.status, "failed")
            self.assertIn("200", rec.error)
            self.assertFalse((Path(tmp) / dl.file_name("2024-01-02")).exists())

    def test_truncated_connection_restarts_whole_file_without_range(self):
        with tempfile.TemporaryDirectory() as tmp, source(self.body, short_first=True) as requests:
            rec = dl.fetch_one("2024-01-02", Path(tmp), attempts=2, sleep=lambda _: None)
            self.assertEqual(rec.status, "complete")
            self.assertEqual(rec.attempts, 2)
            self.assertEqual(len(requests), 2)
            for request in requests:
                self.assertEqual(request["If-Match"], '"synthetic-v1"')
                self.assertNotIn("Range", request)
            self.assertEqual((Path(tmp) / dl.file_name("2024-01-02")).read_bytes(), self.body)
            rows = dl.read_manifest(Path(tmp) / "_manifest.jsonl")
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["status"], "complete")
