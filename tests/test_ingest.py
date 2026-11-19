"""GS-02 downloader behaviour: atomic, verified, budgeted, reconcilable. No network."""
import hashlib
import io
import json
import shutil
import subprocess
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ghost_ships.ingest import download as dl
from ghost_ships.ingest.validation import HEADER

requires_zstd = unittest.skipUnless(shutil.which("zstd"), "external integration requires zstd")


class FakeResponse(io.BytesIO):
    status = 200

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
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.tmp = Path(temporary.name)
        csv_body = (",".join(HEADER) + "\n" +
                    "367000001,2024-01-02 00:00:00,-73,40,1,90,90,SYNTHETIC,IMO1234567,TEST,70,0,12,3,1,70,A\n").encode()
        self.body = (subprocess.run(["zstd", "-q", "-c", "--check"], input=csv_body,
                                   capture_output=True, check=True).stdout
                     if shutil.which("zstd") else b"only for pre-decode rejection tests")

    @requires_zstd
    def test_complete_download_is_atomic_and_hashed(self):
        rec = dl.fetch_one("2024-01-02", self.tmp, opener=opener_for(self.body), sleep=lambda s: None)
        final = self.tmp / "ais-2024-01-02.csv.zst"
        self.assertEqual(rec.status, "complete")
        self.assertTrue(final.exists())
        self.assertFalse(list(self.tmp.glob("*.part")), "a .part file must not survive")
        self.assertEqual(rec.sha256, hashlib.sha256(self.body).hexdigest())
        self.assertEqual(rec.local_bytes, len(self.body))
        self.assertEqual(rec.validation["row_count"], 1)
        self.assertEqual(rec.validation["decoder_returncode"], 0)
        self.assertEqual(Path(rec.validation["path"]), final.resolve())

    def test_truncated_body_never_lands(self):
        opener = opener_for(self.body, served=self.body[:100])
        rec = dl.fetch_one("2024-01-02", self.tmp, opener=opener, sleep=lambda s: None)
        self.assertEqual(rec.status, "failed")
        self.assertIn("size mismatch", rec.error)
        self.assertFalse((self.tmp / "ais-2024-01-02.csv.zst").exists())
        self.assertFalse(list(self.tmp.glob("*.part")))

    @requires_zstd
    def test_transient_failure_is_retried_then_succeeds(self):
        opener = opener_for(self.body, fail_times=2)
        rec = dl.fetch_one("2024-01-02", self.tmp, opener=opener, sleep=lambda s: None)
        self.assertEqual(rec.status, "complete")
        self.assertEqual(rec.attempts, 3)

    @requires_zstd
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

    @requires_zstd
    def test_manifest_roundtrip_and_reconciliation(self):
        manifest = self.tmp / "_manifest.jsonl"
        dl.fetch_one("2024-01-02", self.tmp, opener=opener_for(self.body), sleep=lambda s: None)
        dl.fetch_one("2024-01-03", self.tmp,
                           opener=opener_for(self.body, served=b"short"), sleep=lambda s: None)
        # fetch_one persists the outcome while its per-file writer lock is held.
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

    @requires_zstd
    def test_corrupt_same_size_body_never_completes(self):
        corrupt = bytearray(self.body)
        corrupt[-1] ^= 1
        rec = dl.fetch_one("2024-01-02", self.tmp,
                           opener=opener_for(bytes(corrupt)), attempts=1)
        self.assertEqual(rec.status, "failed")
        self.assertNotEqual(rec.validation["decoder_returncode"], 0)
        self.assertFalse((self.tmp / dl.file_name("2024-01-02")).exists())

    def test_head_get_source_identity_must_match(self):
        for changes in [{"ETag": '"changed"'}, {"ETag": None},
                        {"Content-Length": str(len(self.body) + 1)}, {"Content-Length": None}]:
            requests = []
            def opener(req, timeout=None):
                requests.append(req)
                headers = {"Content-Length": str(len(self.body)), "ETag": '"abc"'}
                if req.get_method() != "HEAD":
                    headers.update(changes)
                return FakeResponse(self.body if req.get_method() != "HEAD" else b"", headers)
            with self.subTest(changes=changes):
                rec = dl.fetch_one("2024-01-02", self.tmp, opener=opener, attempts=1)
                self.assertEqual(rec.status, "failed")
                self.assertIn("identity", rec.error.lower())
                self.assertFalse((self.tmp / dl.file_name("2024-01-02")).exists())
                self.assertEqual(requests[-1].get_header("If-match"), '"abc"')
                self.assertIsNone(requests[-1].get_header("Range"))

    def test_unverifiable_head_never_starts_get(self):
        for size in [None, "0", "-1", "nan", "not-an-int"]:
            calls = []
            def opener(req, timeout=None):
                calls.append(req.get_method())
                return FakeResponse(self.body, {"Content-Length": size, "ETag": '"abc"'})
            with self.subTest(size=size):
                rec = dl.fetch_one("2024-01-02", self.tmp, opener=opener, attempts=1)
                self.assertEqual(rec.status, "failed")
                self.assertEqual(calls, ["HEAD"])

    def test_budget_validation_happens_before_network(self):
        for budget in [0, -1, float("nan"), float("inf")]:
            opener = opener_for(self.body)
            with self.subTest(budget=budget):
                with self.assertRaises(ValueError):
                    dl.plan(["2024-01-02"], budget, opener=opener)
                self.assertEqual(opener.state["calls"], 0)
        with self.assertRaises(ValueError):
            dl.year_dates(2025)

    @requires_zstd
    def test_existing_source_etag_change_is_rejected_without_overwrite(self):
        good = dl.fetch_one("2024-01-02", self.tmp, opener=opener_for(self.body))
        self.assertEqual(good.status, "complete")
        rec = dl.fetch_one("2024-01-02", self.tmp,
                           opener=opener_for(self.body, headers={"ETag": '"new-source"'}))
        self.assertEqual(rec.status, "failed")
        self.assertIn("etag", rec.error.lower())
        self.assertEqual((self.tmp / dl.file_name("2024-01-02")).read_bytes(), self.body)
        report = dl.reconcile(["2024-01-02"], dl.read_manifest(self.tmp / "_manifest.jsonl"))
        self.assertFalse(report["is_complete"])

    @requires_zstd
    def test_failed_attempt_digest_cannot_replace_successful_checksum_baseline(self):
        dl.fetch_one("2024-01-02", self.tmp, opener=opener_for(self.body))
        dl.append_manifest(self.tmp / "_manifest.jsonl", dl.Record(
            "2024-01-02", "synthetic://failed", "unused", "failed", sha256="not-a-complete-checksum"))
        rec = dl.fetch_one("2024-01-02", self.tmp, opener=opener_for(self.body))
        self.assertEqual(rec.status, "skipped-existing")

    def test_budget_snapshot_is_bound_to_fetch_head(self):
        meta = {"server_bytes": len(self.body), "etag": '"planned"'}
        opener = opener_for(self.body)
        rec = dl.fetch_one("2024-01-02", self.tmp, opener=opener, attempts=1, expected_meta=meta)
        self.assertEqual(rec.status, "failed")
        self.assertIn("planned", rec.error)
        self.assertEqual(opener.state["calls"], 1)

    def test_large_body_stops_at_the_verified_compressed_byte_limit(self):
        served = []
        class TrackedResponse(FakeResponse):
            def read(self, size=-1):
                chunk = super().read(size)
                served.append(len(chunk))
                return chunk
        def opener(req, timeout=None):
            headers = {"Content-Length": "10", "ETag": '"abc"'}
            return (FakeResponse(b"", headers) if req.get_method() == "HEAD" else
                    TrackedResponse(b"x" * 10000, headers))
        rec = dl.fetch_one("2024-01-02", self.tmp, opener=opener, attempts=1)
        self.assertEqual(rec.status, "failed")
        self.assertLessEqual(sum(served), 11)
        self.assertFalse(list(self.tmp.glob("*.part")))

    def test_unprotected_source_etag_is_rejected_before_get(self):
        for etag in [None, "", 'W/"weak"', "unquoted"]:
            opener = opener_for(self.body, headers={"ETag": etag})
            with self.subTest(etag=etag):
                rec = dl.fetch_one("2024-01-02", self.tmp, opener=opener, attempts=1)
                self.assertEqual(rec.status, "failed")
                self.assertIn("etag", rec.error.lower())
                self.assertEqual(opener.state["calls"], 1)

    def test_invalid_retry_controls_fail_before_network(self):
        for attempts in [0, -1, 1.5, True]:
            opener = opener_for(self.body)
            with self.subTest(attempts=attempts):
                with self.assertRaises(ValueError):
                    dl.fetch_one("2024-01-02", self.tmp, opener=opener, attempts=attempts)
                self.assertEqual(opener.state["calls"], 0)
        for dates in [[], ["2024-01-02", "2024-01-02"]]:
            with self.assertRaises(ValueError):
                dl.plan(dates, 1, opener=opener_for(self.body))

    @requires_zstd
    def test_publish_never_overwrites_a_file_that_appears_during_get(self):
        final = self.tmp / dl.file_name("2024-01-02")
        base_opener = opener_for(self.body)
        def opener(req, timeout=None):
            if req.get_method() == "GET":
                final.write_bytes(b"evidence-from-another-writer")
            return base_opener(req, timeout=timeout)
        rec = dl.fetch_one("2024-01-02", self.tmp, opener=opener, attempts=1)
        self.assertEqual(rec.status, "failed")
        self.assertEqual(final.read_bytes(), b"evidence-from-another-writer")

    def test_orphan_part_is_preserved_not_treated_as_http_resume(self):
        part = self.tmp / (dl.file_name("2024-01-02") + ".part")
        part.write_bytes(b"orphan-evidence")
        rec = dl.fetch_one("2024-01-02", self.tmp, opener=opener_for(self.body), attempts=1)
        self.assertEqual(rec.status, "failed")
        self.assertEqual(part.read_bytes(), b"orphan-evidence")
        self.assertIn("part", rec.error)

    @requires_zstd
    def test_provider_bare_hex_etag_is_preserved_in_conditional_get(self):
        requests = []
        base = opener_for(self.body, headers={"ETag": "0x123ABC"})
        def opener(req, timeout=None):
            requests.append(req)
            return base(req, timeout=timeout)
        rec = dl.fetch_one("2024-01-02", self.tmp, opener=opener, attempts=1)
        self.assertEqual(rec.status, "complete")
        self.assertEqual(rec.etag, "0x123ABC")
        self.assertEqual(requests[-1].get_header("If-match"), "0x123ABC")

    def test_recorded_probe_matches_the_shipped_manifest_shape(self):
        doc = json.loads((Path(__file__).resolve().parents[1] / "docs/source_manifest.json").read_text())
        self.assertEqual(doc["expected_days"], 366)
        self.assertEqual(doc["reachable_days"] + doc["failed_days"], 366)
        self.assertEqual(len(doc["files"]), 366)
        self.assertIn("caveat", doc)

    @requires_zstd
    def test_refetch_cannot_replace_a_prior_complete_checksum_baseline(self):
        date = "2024-01-02"
        dl.append_manifest(self.tmp / "_manifest.jsonl", dl.Record(
            date, "synthetic://previous", str(self.tmp / dl.file_name(date)), "complete",
            sha256="0" * 64, etag='"abc"', local_bytes=len(self.body), server_bytes=len(self.body)))
        rec = dl.fetch_one(date, self.tmp, opener=opener_for(self.body), attempts=1)
        self.assertEqual(rec.status, "failed")
        self.assertIn("checksum", rec.error)
        self.assertFalse((self.tmp / dl.file_name(date)).exists())
