"""GS-02 downloader behaviour: atomic, verified, budgeted, reconcilable. No network."""
import hashlib
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ghost_ships.ingest import download as dl


class FakeResponse(io.BytesIO):
    def __init__(self, body=b"", headers=None):
        super().__init__(body)
        self.headers = headers or {}

    def __enter__(self):
        return self

    def __exit__(self, *a):
        self.close()


def opener_for(body, *, served=None, headers=None, fail_times=0):
    """served=None -> serve `body`; otherwise serve a (possibly truncated) variant."""
    state = {"calls": 0, "fails": fail_times}
    payload = body if served is None else served
    base = {"Content-Length": str(len(body)), "ETag": '"abc"', "Accept-Ranges": "bytes"}
    base.update(headers or {})

    def opener(req, timeout=None):
        state["calls"] += 1
        if req.get_method() == "HEAD":
            return FakeResponse(b"", base)
        if state["fails"] > 0:
            state["fails"] -= 1
            raise OSError("connection reset")
        return FakeResponse(payload, base)

    opener.state = state
    return opener


class TestDownloader(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.body = b"MMSI,BaseDateTime\n367000001,2024-01-02T00:00:00\n" * 50

    def test_complete_download_is_atomic_and_hashed(self):
        rec = dl.fetch_one("2024-01-02", self.tmp, opener=opener_for(self.body), sleep=lambda s: None)
        final = self.tmp / "ais-2024-01-02.csv.zst"
        self.assertEqual(rec.status, "complete")
        self.assertTrue(final.exists())
        self.assertFalse(list(self.tmp.glob("*.part")), "a .part file must not survive")
        self.assertEqual(rec.sha256, hashlib.sha256(self.body).hexdigest())
        self.assertEqual(rec.local_bytes, len(self.body))

    def test_truncated_body_never_lands(self):
        opener = opener_for(self.body, served=self.body[:100])
        rec = dl.fetch_one("2024-01-02", self.tmp, opener=opener, sleep=lambda s: None)
        self.assertEqual(rec.status, "failed")
        self.assertIn("size mismatch", rec.error)
        self.assertFalse((self.tmp / "ais-2024-01-02.csv.zst").exists())
        self.assertFalse(list(self.tmp.glob("*.part")))

    def test_transient_failure_is_retried_then_succeeds(self):
        opener = opener_for(self.body, fail_times=2)
        rec = dl.fetch_one("2024-01-02", self.tmp, opener=opener, sleep=lambda s: None)
        self.assertEqual(rec.status, "complete")
        self.assertEqual(rec.attempts, 3)

    def test_existing_file_is_not_refetched_or_overwritten(self):
        final = self.tmp / "ais-2024-01-02.csv.zst"
        final.write_bytes(self.body)
        opener = opener_for(self.body)
        rec = dl.fetch_one("2024-01-02", self.tmp, opener=opener, sleep=lambda s: None)
        self.assertEqual(rec.status, "skipped-existing")
        self.assertEqual(final.read_bytes(), self.body)
        self.assertEqual(opener.state["calls"], 1)  # HEAD validates existing size

    def test_existing_truncated_file_fails_without_overwrite(self):
        final = self.tmp / "ais-2024-01-02.csv.zst"
        final.write_bytes(b"short")
        rec = dl.fetch_one("2024-01-02", self.tmp, opener=opener_for(self.body))
        self.assertEqual(rec.status, "failed")
        self.assertEqual(final.read_bytes(), b"short")

    def test_unknown_size_cannot_bypass_budget(self):
        def unavailable(req, timeout=None):
            return FakeResponse(b"", {})
        with self.assertRaises(ValueError):
            dl.plan(["2024-01-02"], 1.0, opener=unavailable)

    def test_invalid_date_cannot_escape_raw_directory(self):
        with self.assertRaises(ValueError):
            dl.file_name("../../2024-01-02")

    def test_budget_guard_blocks_an_unapproved_bulk_pull(self):
        opener = opener_for(b"", headers={"Content-Length": str(200 * 1024 ** 2)})
        with self.assertRaisesRegex(ValueError, "exceeds"):
            dl.plan(dl.year_dates()[:30], budget_gib=1.0, opener=opener)
        small = dl.plan(["2024-01-02"], budget_gib=1.0, opener=opener)
        self.assertEqual(small["total_bytes"], 200 * 1024 ** 2)

    def test_manifest_roundtrip_and_reconciliation(self):
        manifest = self.tmp / "_manifest.jsonl"
        good = dl.fetch_one("2024-01-02", self.tmp, opener=opener_for(self.body), sleep=lambda s: None)
        bad = dl.fetch_one("2024-01-03", self.tmp,
                           opener=opener_for(self.body, served=b"short"), sleep=lambda s: None)
        for rec in (good, bad):
            dl.append_manifest(manifest, rec)
        rows = dl.read_manifest(manifest)
        self.assertEqual(len(rows), 2)
        rep = dl.reconcile(["2024-01-02", "2024-01-03", "2024-01-04"], rows)
        self.assertEqual(rep["complete"], ["2024-01-02"])
        self.assertEqual(rep["failed"], ["2024-01-03"])
        self.assertEqual(rep["missing"], ["2024-01-04"])
        self.assertFalse(rep["is_complete"])

    def test_year_has_366_days_in_2024(self):
        self.assertEqual(len(dl.year_dates(2024)), 366)
        self.assertIn("2024-02-29", dl.year_dates(2024))

    def test_recorded_probe_matches_the_shipped_manifest_shape(self):
        doc = json.loads((Path(__file__).resolve().parents[1] / "docs/source_manifest.json").read_text())
        self.assertEqual(doc["expected_days"], 366)
        self.assertEqual(doc["reachable_days"] + doc["failed_days"], 366)
        self.assertEqual(len(doc["files"]), 366)
        self.assertIn("caveat", doc)
