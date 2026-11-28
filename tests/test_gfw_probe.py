"""GS-04 GFW client and probe: canned responses only, no network or token needed."""
from __future__ import annotations

import importlib.util
import io
import json
import os
import pathlib
import sys
import tempfile
import unittest
import urllib.error
import urllib.parse

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.validation import gfw  # noqa: E402

spec = importlib.util.spec_from_file_location("probe_gfw", ROOT / "scripts/probe_gfw.py")
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)


class FakeResponse:
    def __init__(self, payload, headers=None):
        self._body = json.dumps(payload).encode()
        self.headers = headers or {}

    def read(self):
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeOpener:
    """Serves canned pages keyed by offset and records every request it saw."""
    def __init__(self, pages=None, error=None, headers=None):
        self.pages, self.error, self.headers, self.requests = pages or {}, error, headers, []

    def __call__(self, req, timeout=None):
        self.requests.append(req)
        if self.error:
            code, body = self.error
            raise urllib.error.HTTPError(req.full_url, code, "err", {}, io.BytesIO(body.encode()))
        q = urllib.parse.parse_qs(urllib.parse.urlsplit(req.full_url).query)
        return FakeResponse(self.pages[int(q.get("offset", ["0"])[0])], self.headers)


def page(ids, next_offset, total=5, versions=("public-global-gaps-events:v4.0",)):
    return {"entries": [{"id": i} for i in ids], "total": total, "limit": 2,
            "offset": 0, "nextOffset": next_offset, "metadata": {"datasets": list(versions)}}


class TestRequests(unittest.TestCase):
    def test_request_uses_gateway_v3_token_and_custom_user_agent(self):
        op = FakeOpener({0: page([1], None, total=1)})
        gfw.get_events("tok", [gfw.GAPS_DATASET], "2024-01-01", "2024-01-04", 5, 0, opener=op)
        req = op.requests[0]
        self.assertTrue(req.full_url.startswith("https://gateway.api.globalfishingwatch.org/v3/events?"))
        self.assertEqual(req.get_header("Authorization"), "Bearer tok")
        self.assertTrue(req.get_header("User-agent").startswith("ghost-ships"))
        q = urllib.parse.parse_qs(urllib.parse.urlsplit(req.full_url).query)
        self.assertEqual(q["datasets[0]"], [gfw.GAPS_DATASET])
        self.assertEqual(q["end-date"], ["2024-01-04"])

    def test_missing_token_is_blocked_not_zero(self):
        op = FakeOpener({0: page([], None, total=0)})
        with self.assertRaises(gfw.GFWBlocked):
            gfw.fetch_all(None, gfw.GAPS_DATASET, "2024-01-01", "2024-01-04", opener=op)
        self.assertEqual(op.requests, [])

    def test_refused_access_is_blocked(self):
        for code in (401, 403):
            with self.assertRaises(gfw.GFWBlocked):
                gfw.fetch_all("tok", gfw.GAPS_DATASET, "a", "b",
                              opener=FakeOpener(error=(code, '{"error":"no"}')))

    def test_other_http_errors_are_errors_not_blocked(self):
        with self.assertRaises(gfw.GFWError) as ctx:
            gfw.fetch_all("tok", "bad:latest", "a", "b", opener=FakeOpener(error=(404, "nf")))
        self.assertNotIsInstance(ctx.exception, gfw.GFWBlocked)

    def test_token_comes_from_process_environment_only(self):
        old = os.environ.pop("GFW_TOKEN", None)
        try:
            self.assertIsNone(gfw.gfw_token())
            os.environ["GFW_TOKEN"] = "abc"
            self.assertEqual(gfw.gfw_token(), "abc")
        finally:
            os.environ.pop("GFW_TOKEN", None)
            if old is not None:
                os.environ["GFW_TOKEN"] = old


class TestPagination(unittest.TestCase):
    def test_follows_next_offset_to_the_end(self):
        op = FakeOpener({0: page([1, 2], 2), 2: page([3, 4], 4), 4: page([5], None)})
        r = gfw.fetch_all("tok", gfw.GAPS_DATASET, "a", "b", page_size=2, opener=op)
        self.assertEqual([e["id"] for e in r["entries"]], [1, 2, 3, 4, 5])
        self.assertEqual((r["pages"], r["total"], r["complete"]), (3, 5, True))
        self.assertEqual(r["versions"], ["public-global-gaps-events:v4.0"])

    def test_page_cap_is_reported_incomplete(self):
        op = FakeOpener({0: page([1, 2], 2), 2: page([3, 4], 4)})
        r = gfw.fetch_all("tok", gfw.GAPS_DATASET, "a", "b", page_size=2, max_pages=2, opener=op)
        self.assertFalse(r["complete"])
        self.assertEqual(len(r["entries"]), 4)

    def test_non_advancing_offset_fails_instead_of_looping(self):
        op = FakeOpener({0: page([1], 0)})
        with self.assertRaisesRegex(gfw.GFWError, "did not advance"):
            gfw.fetch_all("tok", gfw.GAPS_DATASET, "a", "b", opener=op)

    def test_version_also_read_from_header(self):
        self.assertEqual(gfw.dataset_versions({}, {"x-datasets": "a:v1, b:v2"}), ["a:v1", "b:v2"])


class TestEventHelpers(unittest.TestCase):
    ev = {"start": "2023-12-15T12:54:00Z", "end": "2024-01-20T23:52:00Z",
          "regions": {"eez": ["8456"]}, "vessel": {"ssvid": "367535260", "type": "fishing"}}

    def test_location_is_by_eez_label_list_not_flag(self):
        self.assertTrue(gfw.in_eez(self.ev, ["8456", "8453"]))
        self.assertTrue(gfw.in_eez({"regions": {"eez": ["8404", "8456"]}}, ["8456"]))
        self.assertFalse(gfw.in_eez({"regions": {"eez": ["8404"]}, "vessel": {"flag": "USA"}},
                                    ["8456", "8453"]))
        self.assertFalse(gfw.in_eez({}, ["8456"]))
        self.assertTrue(gfw.in_eez({"regions": {"eez": [8456]}}, ["8456"]))

    def test_window_semantics_end_exclusive(self):
        self.assertFalse(gfw.starts_in_window(self.ev, "2024-01-01", "2024-01-04"))
        self.assertTrue(gfw.spans_window(self.ev, "2024-01-01", "2024-01-04"))
        inside = dict(self.ev, start="2024-01-03T23:00:00Z")
        self.assertTrue(gfw.starts_in_window(inside, "2024-01-01", "2024-01-04"))
        self.assertFalse(gfw.starts_in_window(dict(self.ev, start="2024-01-04T00:00:00Z"),
                                              "2024-01-01", "2024-01-04"))

    def test_gear_and_ssvid(self):
        self.assertFalse(gfw.is_gear(self.ev))
        self.assertTrue(gfw.is_gear({"vessel": {"type": "gear"}}))
        self.assertEqual(gfw.ssvid(self.ev), "367535260")
        self.assertIsNone(gfw.ssvid({"vessel": {"ssvid": ""}}))

    def test_payload_ssvid_search_is_field_exact(self):
        payload = {"entries": [{"selfReportedInfo": [{"ssvid": "367535260"}]}]}
        self.assertTrue(gfw.payload_has_ssvid(payload, "367535260"))
        self.assertFalse(gfw.payload_has_ssvid(payload, "36753526"))
        self.assertFalse(gfw.payload_has_ssvid({"name": "367535260"}, "367535260"))


class TestProbeHelpers(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.f = pathlib.Path(self.tmp.name) / "ais-2024-01-01.csv.zst"
        self.f.write_text("mmsi,base_date_time\n367000001,x\n367000001,y\n12345,z\n999000000,w\n")

    def test_noaa_count_scans_once_and_marks_missing_files(self):
        missing = self.f.with_name("ais-2024-01-02.csv.zst")
        c = probe.count_mmsis_in_noaa({"367000001", "111111111"}, [self.f, missing], ["cat"])
        self.assertEqual(c["367000001"], {self.f.name: 2, missing.name: None})
        self.assertEqual(c["111111111"][self.f.name], 0)

    def test_noaa_sample_skips_header_and_invalid_mmsi(self):
        self.assertEqual(probe.sample_noaa_mmsis(self.f, 5, ["cat"]), ["367000001", "999000000"])

    def test_decoder_failure_is_not_zero_rows(self):
        with self.assertRaises(RuntimeError):
            probe.count_mmsis_in_noaa({"367000001"}, [self.f], ["false"])

    def test_probe_without_token_exits_blocked_and_writes_summary(self):
        old = os.environ.pop("GFW_TOKEN", None)
        try:
            out = pathlib.Path(self.tmp.name) / "summary.json"
            rc = probe.main(["--summary", str(out), "--cache-dir", self.tmp.name,
                             "--raw-dir", self.tmp.name])
            self.assertEqual(rc, 2)
            s = json.loads(out.read_text())
            self.assertEqual(s["status"], "BLOCKED")
            self.assertEqual(s["datasets"], {})
        finally:
            if old is not None:
                os.environ["GFW_TOKEN"] = old

    def test_summary_is_aggregate_only(self):
        result = {"dataset": gfw.GAPS_DATASET, "versions": ["v4"], "total": 3, "pages": 1,
                  "complete": True, "entries": [
                      {"id": "a", "start": "2023-01-01", "end": "2024-02-01",
                       "regions": {"eez": ["8456"]}, "vessel": {"ssvid": "367000001", "type": "fishing"},
                       "distances": {"startDistanceFromShoreKm": 120}, "gap": {"durationHours": "10"}},
                      {"id": "b", "start": "2024-01-02", "regions": {"eez": ["8453"]},
                       "vessel": {"ssvid": "941000000", "type": "gear"}},
                      {"id": "c", "start": "2024-01-02", "regions": {"eez": ["8404"]},
                       "vessel": {"ssvid": "311000000", "type": "cargo"}}]}
        s = probe.summarize(result, ("8456", "8453"), "2024-01-01", "2024-01-04")
        self.assertEqual((s["in_us_eez"], s["in_us_eez_non_gear"]), (2, 1))
        self.assertEqual(s["non_gear_spanning_whole_window"], 1)
        self.assertEqual(s["non_gear_starting_in_window"], 0)
        self.assertNotIn("367000001", json.dumps(s))


if __name__ == "__main__":
    unittest.main()
