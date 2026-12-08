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


def page(ids, next_offset, total=5, versions=("public-global-gaps-events:v5.0",)):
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
        self.assertEqual(q["datasets[0]"], ["public-global-gaps-events:v5.0"])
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
        self.assertEqual(r["versions"], ["public-global-gaps-events:v5.0"])
        self.assertEqual(r["duplicate_ids"], 0)

    def test_page_cap_is_reported_incomplete(self):
        op = FakeOpener({0: page([1, 2], 2), 2: page([3, 4], 4)})
        r = gfw.fetch_all("tok", gfw.GAPS_DATASET, "a", "b", page_size=2, max_pages=2, opener=op)
        self.assertFalse(r["complete"])
        self.assertEqual(len(r["entries"]), 4)

    def test_non_advancing_offset_fails_instead_of_looping(self):
        op = FakeOpener({0: page([1], 0)})
        with self.assertRaisesRegex(gfw.GFWError, "not contiguous"):
            gfw.fetch_all("tok", gfw.GAPS_DATASET, "a", "b", opener=op)

    def test_capped_walk_with_skipped_offsets_fails(self):
        # review: 0 -> 100 -> 5000 with an empty page used to pass as a "capped" walk
        op = FakeOpener({0: page([1, 2], 100, total=8711), 100: page([], 5000, total=8711)})
        with self.assertRaisesRegex(gfw.GFWError, "not contiguous"):
            gfw.fetch_all("tok", gfw.GAPS_DATASET, "a", "b", page_size=2, max_pages=2, opener=op)

    def test_empty_page_that_points_onward_fails(self):
        op = FakeOpener({0: page([1, 2], 2, total=9), 2: page([], 2, total=9)})
        with self.assertRaisesRegex(gfw.GFWError, "not contiguous"):
            gfw.fetch_all("tok", gfw.GAPS_DATASET, "a", "b", page_size=2, max_pages=3, opener=op)

    def test_running_count_above_total_fails(self):
        op = FakeOpener({0: page([1, 2, 3], None, total=2)})
        with self.assertRaisesRegex(gfw.GFWError, "more than total"):
            gfw.fetch_all("tok", gfw.GAPS_DATASET, "a", "b", opener=op)

    def test_truncated_walk_fails_instead_of_reporting_complete(self):
        op = FakeOpener({0: page([1], None, total=5)})
        with self.assertRaisesRegex(gfw.GFWError, "inconsistent pagination"):
            gfw.fetch_all("tok", gfw.GAPS_DATASET, "a", "b", opener=op)

    def test_total_changing_mid_walk_fails(self):
        op = FakeOpener({0: page([1, 2], 2, total=4), 2: page([3, 4], None, total=6)})
        with self.assertRaisesRegex(gfw.GFWError, "total changed"):
            gfw.fetch_all("tok", gfw.GAPS_DATASET, "a", "b", page_size=2, opener=op)

    def test_malformed_page_shape_fails(self):
        bad = {"entries": None, "total": 1, "nextOffset": None}
        with self.assertRaisesRegex(gfw.GFWError, "entries"):
            gfw.fetch_all("tok", gfw.GAPS_DATASET, "a", "b", opener=FakeOpener({0: bad}))
        with self.assertRaisesRegex(gfw.GFWError, "total"):
            gfw.fetch_all("tok", gfw.GAPS_DATASET, "a", "b",
                          opener=FakeOpener({0: {"entries": [], "nextOffset": None}}))

    def test_duplicate_ids_are_reported_separately(self):
        op = FakeOpener({0: page([1, 1, 2], None, total=3)})
        r = gfw.fetch_all("tok", gfw.GAPS_DATASET, "a", "b", opener=op)
        self.assertEqual((len(r["entries"]), r["duplicate_ids"], r["complete"]), (3, 1, True))

    def test_pinned_version_is_enforced(self):
        ok = gfw.fetch_all("tok", gfw.GAPS_DATASET, "a", "b", expected_version="v5.0",
                           opener=FakeOpener({0: page([1], None, total=1)}))
        self.assertTrue(ok["complete"])
        drift = FakeOpener({0: page([1], None, total=1, versions=("public-global-gaps-events:v6.0",))})
        with self.assertRaisesRegex(gfw.GFWError, "not the requested dataset"):
            gfw.fetch_all("tok", gfw.GAPS_DATASET, "a", "b", expected_version="v5.0", opener=drift)
        other = FakeOpener({0: page([1], None, total=1,
                                    versions=("public-global-port-visits-events:v5.0",))})
        with self.assertRaisesRegex(gfw.GFWError, "not the requested dataset"):
            gfw.fetch_all("tok", gfw.GAPS_DATASET, "a", "b", expected_version="v5.0", opener=other)
        silent = FakeOpener({0: page([1], None, total=1, versions=())})
        with self.assertRaisesRegex(gfw.GFWError, "cannot be verified"):
            gfw.fetch_all("tok", gfw.GAPS_DATASET, "a", "b", expected_version="v5.0", opener=silent)

    def test_requests_use_explicit_version_not_latest(self):
        for name in (gfw.GAPS_DATASET, *gfw.ENCOUNTER_DATASETS, gfw.PORT_VISITS_DATASET):
            self.assertTrue(name.endswith(":v5.0"), name)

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

    def test_encounter_has_two_participants(self):
        enc = {"vessel": {"ssvid": "210631000"},
               "encounter": {"vessel": {"ssvid": "273355780", "type": "fishing"}}}
        self.assertEqual(gfw.partner_ssvid(enc), "273355780")
        self.assertEqual(gfw.participant_ssvids(enc), ["210631000", "273355780"])
        self.assertEqual(gfw.participant_ssvids(self.ev), ["367535260"])


class TestVesselIdentity(unittest.TestCase):
    def rec(self, mmsi, frm, to):
        return {"ssvid": mmsi, "transmissionDateFrom": frm, "transmissionDateTo": to}

    def test_only_a_record_transmitting_in_the_window_is_a_match(self):
        old = [{"selfReportedInfo": [self.rec("367000001", "2012-05-25 15:16:29 UTC",
                                              "2013-11-02 08:00:00 UTC")]}]
        self.assertEqual(gfw.dated_identity_match(old, "367000001", "2024-01-01", "2024-01-02"),
                         "ssvid_outside_window")
        cur = old + [{"selfReportedInfo": [self.rec("367000001", "2023-06-01 00:00:00 UTC",
                                                    "2024-03-01 00:00:00 UTC")]}]
        self.assertEqual(gfw.dated_identity_match(cur, "367000001", "2024-01-01", "2024-01-02"),
                         "dated_match")

    def test_registry_or_undated_ssvid_is_not_a_broadcast_match(self):
        reg = [{"registryInfo": [self.rec("367000001", "2023-01-01 00:00:00 UTC",
                                          "2025-01-01 00:00:00 UTC")]}]
        self.assertEqual(gfw.dated_identity_match(reg, "367000001", "2024-01-01", "2024-01-02"),
                         "no_ssvid_match")
        undated = [{"selfReportedInfo": [{"ssvid": "367000001"}]}]
        self.assertEqual(gfw.dated_identity_match(undated, "367000001", "2024-01-01", "2024-01-02"),
                         "ssvid_undated")

    def test_undated_or_unparseable_is_unknown_not_outside(self):
        win = ("367000001", "2024-01-01", "2024-01-02")
        no_end = [{"selfReportedInfo": [self.rec("367000001", "2023-01-01 00:00:00 UTC", None)]}]
        junk = [{"selfReportedInfo": [self.rec("367000001", "garbage-value-xx", "garbage-value-zz")]}]
        naive = [{"selfReportedInfo": [self.rec("367000001", "2023-01-01T00:00:00", "2025-01-01T00:00:00")]}]
        for entries in (no_end, junk, naive):
            self.assertEqual(gfw.dated_identity_match(entries, *win), "ssvid_undated")
        old = [{"selfReportedInfo": [self.rec("367000001", "2012-05-25 15:16:29 UTC",
                                              "2013-11-02 08:00:00 UTC")]}]
        self.assertEqual(gfw.dated_identity_match(old + junk, *win), "ssvid_undated")  # unknown beats "outside"
        self.assertEqual(gfw.dated_identity_match(old, *win), "ssvid_outside_window")

    def test_timezone_offsets_are_converted_to_utc(self):
        win = ("367000001", "2024-01-01", "2024-01-02")
        # ends 2024-01-01T03:00+05:00 = 2023-12-31 22:00 UTC: before the window
        before = [{"selfReportedInfo": [self.rec("367000001", "2023-01-01T00:00:00+05:00",
                                                 "2024-01-01T03:00:00+05:00")]}]
        self.assertEqual(gfw.dated_identity_match(before, *win), "ssvid_outside_window")
        # ends 2023-12-31T20:00-05:00 = 2024-01-01 01:00 UTC: inside the window
        inside = [{"selfReportedInfo": [self.rec("367000001", "2023-01-01T00:00:00Z",
                                                 "2023-12-31T20:00:00-05:00")]}]
        self.assertEqual(gfw.dated_identity_match(inside, *win), "dated_match")

    def test_search_follows_since_token_across_pages(self):
        pages = {None: {"entries": [{"id": "a"}], "since": "tok2", "total": 2},
                 "tok2": {"entries": [{"id": "b"}], "since": None, "total": 2}}
        seen = []

        def opener(req, timeout=None):
            q = urllib.parse.parse_qs(urllib.parse.urlsplit(req.full_url).query)
            since = q.get("since", [None])[0]
            seen.append(since)
            return FakeResponse(pages[since])
        r = gfw.search_vessel_all("tok", "367000001", opener=opener)
        self.assertEqual(([e["id"] for e in r["entries"]], r["complete"], seen),
                         (["a", "b"], True, [None, "tok2"]))

    def test_capped_search_without_a_dated_match_is_inconclusive(self):
        old = [{"selfReportedInfo": [self.rec("367000001", "2012-05-25 15:16:29 UTC",
                                              "2013-11-02 08:00:00 UTC")]}]
        hit = [{"selfReportedInfo": [self.rec("367000001", "2023-06-01 00:00:00 UTC",
                                              "2024-03-01 00:00:00 UTC")]}]
        win = ("367000001", "2024-01-01", "2024-01-02")
        self.assertEqual(gfw.identity_outcome({"entries": [], "complete": False}, *win),
                         "inconclusive_capped")
        self.assertEqual(gfw.identity_outcome({"entries": old, "complete": False}, *win),
                         "inconclusive_capped")
        self.assertEqual(gfw.identity_outcome({"entries": hit, "complete": False}, *win),
                         "dated_match")
        self.assertEqual(gfw.identity_outcome({"entries": [], "complete": True}, *win),
                         "no_ssvid_match")

    def test_identity_search_is_pinned_and_checked(self):
        self.assertEqual(gfw.VESSEL_IDENTITY_DATASET, "public-global-vessel-identity:v5.0")
        urls = []

        def ok(req, timeout=None):
            urls.append(req.full_url)
            return FakeResponse({"entries": [], "since": None, "total": 0},
                                {"x-deprecated-dataset": "a:v4.0=a:v5.0",
                                 "x-datasets": "public-global-vessel-identity:v5.0"})
        r = gfw.search_vessel_all("tok", "367000001", expected_version="v5.0", opener=ok)
        q = urllib.parse.parse_qs(urllib.parse.urlsplit(urls[0]).query)
        self.assertEqual(q["datasets[0]"], ["public-global-vessel-identity:v5.0"])
        self.assertEqual(r["deprecated"], ["a:v4.0=a:v5.0"])
        drift = lambda req, timeout=None: FakeResponse(  # noqa: E731
            {"entries": [], "since": None, "total": 0}, {"x-datasets": "public-global-vessel-identity:v6.0"})
        with self.assertRaisesRegex(gfw.GFWError, "not the requested dataset"):
            gfw.search_vessel_all("tok", "367000001", expected_version="v5.0", opener=drift)
        silent = lambda req, timeout=None: FakeResponse({"entries": [], "since": None, "total": 0})  # noqa: E731
        with self.assertRaisesRegex(gfw.GFWError, "cannot be verified"):
            gfw.search_vessel_all("tok", "367000001", expected_version="v5.0", opener=silent)

    def test_search_empty_page_with_cursor_is_not_a_completed_search(self):
        # reviewer's counterexample: total=2, an empty page, a nonempty cursor
        trunc = lambda req, timeout=None: FakeResponse({"entries": [], "since": "next", "total": 2})  # noqa: E731
        with self.assertRaisesRegex(gfw.GFWError, "empty but carried a cursor"):
            gfw.search_vessel_all("tok", "367000001", opener=trunc)

    def test_search_ending_short_of_total_fails(self):
        short = lambda req, timeout=None: FakeResponse({"entries": [{"id": "a"}], "since": None, "total": 2})  # noqa: E731
        with self.assertRaisesRegex(gfw.GFWError, "ended with 1 entries but total=2"):
            gfw.search_vessel_all("tok", "367000001", opener=short)

    def test_search_total_must_be_present_and_stable(self):
        none = lambda req, timeout=None: FakeResponse({"entries": [], "since": None})  # noqa: E731
        with self.assertRaisesRegex(gfw.GFWError, "'total'"):
            gfw.search_vessel_all("tok", "367000001", opener=none)
        pages = {None: {"entries": [{"id": "a"}], "since": "t2", "total": 2},
                 "t2": {"entries": [{"id": "b"}], "since": None, "total": 3}}

        def shift(req, timeout=None):
            q = urllib.parse.parse_qs(urllib.parse.urlsplit(req.full_url).query)
            return FakeResponse(pages[q.get("since", [None])[0]])
        with self.assertRaisesRegex(gfw.GFWError, "total changed"):
            gfw.search_vessel_all("tok", "367000001", opener=shift)

    def test_search_repeating_token_fails_and_cap_is_incomplete(self):
        loop = lambda req, timeout=None: FakeResponse({"entries": [{"id": "x"}], "since": "same", "total": 99})  # noqa: E731
        with self.assertRaisesRegex(gfw.GFWError, "repeated"):
            gfw.search_vessel_all("tok", "367000001", opener=loop)
        n = iter(range(100))
        fresh = lambda req, timeout=None: FakeResponse({"entries": [{"id": "x"}], "since": f"t{next(n)}", "total": 99})  # noqa: E731
        self.assertFalse(gfw.search_vessel_all("tok", "367000001", max_pages=3, opener=fresh)["complete"])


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

    def test_encounter_partner_absent_from_noaa_is_reported(self):
        events = [{"id": "e1", "regions": {"eez": ["8456"]}, "vessel": {"ssvid": "367000001", "type": "fishing"},
                   "encounter": {"vessel": {"ssvid": "111000000", "type": "fishing"}}}]
        missing = self.f.with_name("ais-2024-01-02.csv.zst")
        r = probe.noaa_presence(events, ("8456",), [self.f, missing], ["cat"], pairs=True)
        self.assertEqual(r["primary"], {"mmsis": 1, "present": 1})
        self.assertEqual(r["partner"], {"mmsis": 1, "present": 0})
        self.assertEqual((r["events"], r["events_all_participants_present"],
                          r["events_all_participants_unknown"]), (1, 0, 0))
        self.assertEqual((r["noaa_files_checked"], r["noaa_files_missing"]),
                         ([self.f.name], [missing.name]))

    def test_encounter_with_missing_partner_ssvid_is_unknown_not_dropped(self):
        events = [{"id": "e1", "regions": {"eez": ["8456"]}, "vessel": {"ssvid": "367000001", "type": "fishing"},
                   "encounter": {"vessel": {"ssvid": "111000000", "type": "fishing"}}},
                  {"id": "e2", "regions": {"eez": ["8456"]}, "vessel": {"ssvid": "367000001", "type": "fishing"},
                   "encounter": {"vessel": {"type": "carrier"}}}]
        r = probe.noaa_presence(events, ("8456",), [self.f], ["cat"], pairs=True)
        self.assertEqual(r["events"], 2)                     # denominator keeps every event
        self.assertEqual(r["partner_ssvid_missing"], 1)
        self.assertEqual(r["events_all_participants_unknown"], 1)
        self.assertEqual(r["events_all_participants_present"], 0)
        gaps = probe.noaa_presence(events, ("8456",), [self.f], ["cat"])
        self.assertNotIn("partner", gaps)                    # non-pair datasets have no partner block

    def test_event_without_primary_ssvid_stays_visible(self):
        events = [{"id": "g1", "regions": {"eez": ["8456"]}, "vessel": {"ssvid": "367000001", "type": "fishing"}},
                  {"id": "g2", "regions": {"eez": ["8456"]}, "vessel": {"type": "fishing"}}]
        r = probe.noaa_presence(events, ("8456",), [self.f], ["cat"])
        self.assertEqual((r["events"], r["primary_ssvid_missing"], r["primary"]["mmsis"]), (2, 1, 1))

    def test_other_dataset_spelling_only_after_not_found(self):
        calls = []

        def fake(token, name, *args, **kw):
            calls.append(name)
            if name.startswith("public-global-encounters-events"):
                raise gfw.GFWHTTPError(404, "HTTP 404: nf")
            return {"dataset": name}
        orig = gfw.fetch_all
        gfw.fetch_all = fake
        try:
            r, attempts, err = probe.fetch_dataset("tok", "encounters", "a", "b", 10, 1, "v5.0")
            self.assertEqual(r["dataset"], "public-global-encounter-events:v5.0")
            self.assertEqual((len(attempts), err), (1, None))
            # a non-"unknown dataset" failure is this dataset's error, never a fallback
            gfw.fetch_all = lambda *a, **k: (_ for _ in ()).throw(gfw.GFWError("total changed"))
            r, attempts, err = probe.fetch_dataset("tok", "encounters", "a", "b", 10, 1, "v5.0")
            self.assertIsNone(r); self.assertEqual(attempts, []); self.assertIn("total changed", err)
            # a 400 about dates is not a spelling problem
            gfw.fetch_all = lambda *a, **k: (_ for _ in ()).throw(gfw.GFWHTTPError(400, "HTTP 400: bad start-date"))
            r, attempts, err = probe.fetch_dataset("tok", "encounters", "a", "b", 10, 1, "v5.0")
            self.assertIsNone(r); self.assertEqual(attempts, [])
            # gaps never falls back
            gfw.fetch_all = lambda *a, **k: (_ for _ in ()).throw(gfw.GFWHTTPError(404, "HTTP 404: nf"))
            r, attempts, err = probe.fetch_dataset("tok", "gaps", "a", "b", 10, 1, "v5.0")
            self.assertIsNone(r); self.assertEqual(attempts, []); self.assertIn("404", err)
        finally:
            gfw.fetch_all = orig

    def test_tiny_mode_is_small_and_labelled(self):
        old = os.environ.pop("GFW_TOKEN", None)
        try:
            out = pathlib.Path(self.tmp.name) / "tiny.json"
            rc = probe.main(["--tiny", "--summary", str(out), "--cache-dir", self.tmp.name,
                             "--raw-dir", self.tmp.name])
            s = json.loads(out.read_text())
            self.assertEqual((rc, s["status"], s["mode"]), (2, "BLOCKED", "tiny"))
            self.assertEqual(s["window"], {"start": "2024-01-01", "end_exclusive": "2024-01-02"})
            self.assertEqual((s["page_size"], s["max_pages"]), (2, 3))
        finally:
            if old is not None:
                os.environ["GFW_TOKEN"] = old

    def test_tiny_refuses_options_it_would_override(self):
        with self.assertRaises(SystemExit):
            probe.main(["--tiny", "--end", "2024-01-05", "--summary", str(pathlib.Path(self.tmp.name) / "x.json")])
        with self.assertRaises(SystemExit):
            probe.main(["--tiny", "--datasets", "gaps", "--summary", str(pathlib.Path(self.tmp.name) / "x.json")])

    def test_summary_is_aggregate_only(self):
        result = {"dataset": gfw.GAPS_DATASET, "versions": ["v4"], "total": 3, "pages": 1,
                  "complete": True, "entries": [
                      {"id": "a", "start": "2023-01-01T00:00:00.000Z", "end": "2024-02-01T00:00:00.000Z",
                       "regions": {"eez": ["8456"]}, "vessel": {"ssvid": "367000001", "type": "fishing"},
                       "distances": {"startDistanceFromShoreKm": 120}, "gap": {"durationHours": "10"}},
                      {"id": "b", "start": "2024-01-02T00:00:00.000Z", "regions": {"eez": ["8453"]},
                       "vessel": {"ssvid": "941000000", "type": "gear"}},
                      {"id": "c", "start": "2024-01-02T00:00:00.000Z", "regions": {"eez": ["8404"]},
                       "vessel": {"ssvid": "311000000", "type": "cargo"}}]}
        s = probe.summarize(result, ("8456", "8453"), "2024-01-01", "2024-01-04")
        self.assertEqual((s["in_us_eez"], s["in_us_eez_non_gear"]), (2, 1))
        self.assertEqual(s["non_gear_spanning_whole_window"], 1)
        self.assertEqual(s["non_gear_starting_in_window"], 0)
        self.assertNotIn("367000001", json.dumps(s))




# ---------------------------------------------------------------- end-to-end main()
import io, urllib.error, urllib.parse
from unittest import mock


class _Resp:
    def __init__(self, body, headers=None):
        self._b = json.dumps(body).encode(); self.headers = headers or {}
    def read(self): return self._b
    def getheader(self, k, d=None): return self.headers.get(k, d)
    def __enter__(self): return self
    def __exit__(self, *a): return False


def _http_error(url, code, msg="nf"):
    return urllib.error.HTTPError(url, code, msg, {}, io.BytesIO(json.dumps({"message": msg}).encode()))


def _event(i, ssvid="123456789", eez="8404"):
    return {"id": f"e{i}", "type": "gap", "start": "2024-01-01T01:00:00.000Z",
            "end": "2024-01-01T02:00:00.000Z", "regions": {"eez": [eez]},
            "vessel": {"ssvid": ssvid, "type": "fishing"}}


class FakeGFW:
    """Routes urlopen(Request) by dataset; behaviour per dataset base is configurable."""
    def __init__(self, behaviour, eez="8404"):
        self.behaviour = behaviour; self.urls = []; self.eez = eez; self.n = 0
    def __call__(self, req, timeout=None):
        url = req.full_url if hasattr(req, "full_url") else req
        self.urls.append(url)
        q = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
        ds = q.get("datasets[0]", [""])[0]
        base, ver = ds.split(":")
        how = self.behaviour.get(base, "ok")
        if isinstance(how, tuple):
            raise _http_error(url, how[0], how[1])
        if isinstance(how, int):
            raise _http_error(url, how, "dataset not found" if how not in (400, 422) else "bad start-date")
        if how == "timeout":
            raise TimeoutError("timed out")
        if "/vessels/search" in url and how == "capped":     # endless distinct cursors
            self.n += 1
            return _Resp({"entries": [{"id": f"x{self.n}", "selfReportedInfo": [{"ssvid": "999"}]}],
                          "total": 1000, "since": f"c{self.n}", "metadata": {"datasets": [ds]}})
        if "/vessels/search" in url and how == "bad_sri":
            return _Resp({"entries": [{"id": "v", "selfReportedInfo": {"ssvid": "1"}}],
                          "total": 1, "since": None, "metadata": {"datasets": [ds]}})
        if "/vessels/search" in url:
            m = q["query"][0]
            return _Resp({"entries": [{"id": "v" + m, "selfReportedInfo": [{
                "ssvid": m, "transmissionDateFrom": "2023-01-01 00:00:00 UTC",
                "transmissionDateTo": "2024-06-01 00:00:00 UTC"}]}],
                "total": 1, "since": None, "metadata": {"datasets": [ds]}})
        allev = [_event(0, eez=self.eez), _event(1, eez=self.eez)]
        lim, off = int(q.get("limit", ["100"])[0]), int(q.get("offset", ["0"])[0])
        page = allev[off:off + lim]
        nxt = off + len(page) if off + len(page) < len(allev) else None
        return _Resp({"entries": page, "total": len(allev), "limit": lim, "offset": off,
                      "nextOffset": nxt, "metadata": {"datasets": [ds]}})


@mock.patch.dict(os.environ, {"GFW_TOKEN": "test-token"})
class TestMainEndToEnd(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def run_main(self, behaviour, *extra, sample=None, sample_n="0", eez="8404"):
        out = pathlib.Path(self.tmp.name) / f"s{len(os.listdir(self.tmp.name))}.json"
        fake = FakeGFW(behaviour, eez=eez)
        with mock.patch("urllib.request.urlopen", fake), \
             mock.patch.object(probe, "client_provenance", return_value={"client_commit": "x", "client_dirty": False}), \
             mock.patch.object(probe, "sample_noaa_mmsis", return_value=sample or []), \
             mock.patch.object(probe.time, "sleep", lambda *_: None), \
             mock.patch("sys.stdout", io.StringIO()), mock.patch("sys.stderr", io.StringIO()):
            rc = probe.main(["--summary", str(out), "--cache-dir", self.tmp.name,
                             "--raw-dir", self.tmp.name, "--sample-mmsis", sample_n,
                             "--decoder", "cat", "--end", "2024-01-02",
                             "--datasets", "gaps,encounters", "--version", "v5.0", *extra])
        return rc, json.loads(out.read_text()), fake

    def noaa_day(self):
        probe.noaa_file(pathlib.Path(self.tmp.name), "2024-01-01").write_text("")

    def test_identity_path_ok(self):
        self.noaa_day()
        rc, s, _ = self.run_main({}, sample=["111111111", "222222222"], sample_n="2")
        self.assertEqual((rc, s["status"]), (0, "ok"))
        self.assertEqual((s["noaa_to_gfw"]["status"], s["noaa_to_gfw"]["dated_match"]), ("ok", 2))
        self.assertIn("no_repeated_cursor", s["noaa_to_gfw"]["checks_enforced"])

    def test_identity_skipped_is_not_ok(self):
        rc, s, _ = self.run_main({}, sample_n="2")        # no NOAA file in raw-dir
        self.assertEqual((rc, s["status"], s["noaa_to_gfw"]["status"]), (1, "partial", "skipped"))

    def test_identity_empty_sample_is_not_ok(self):
        self.noaa_day()
        rc, s, _ = self.run_main({}, sample=[], sample_n="2")
        self.assertEqual((rc, s["status"], s["noaa_to_gfw"]["status"]), (1, "partial", "error"))

    def test_all_datasets_fail_identity_ok_is_partial(self):
        self.noaa_day()
        rc, s, _ = self.run_main({gfw.GAPS_BASE: 404, **{b: 404 for b in gfw.ENCOUNTER_BASES}},
                                 sample=["111111111"], sample_n="1")
        self.assertEqual((rc, s["status"]), (1, "partial"))

    def test_blocked_mid_run_keeps_earlier_datasets(self):
        rc, s, _ = self.run_main({gfw.ENCOUNTER_BASES[0]: (403, "forbidden")})
        self.assertEqual((rc, s["status"]), (2, "BLOCKED"))
        self.assertEqual(s["datasets"]["gaps"]["status"], "ok")

    def test_blocked_during_identity(self):
        self.noaa_day()
        rc, s, _ = self.run_main({gfw.VESSEL_IDENTITY_BASE: (401, "unauthorized")},
                                 sample=["111111111"], sample_n="1")
        self.assertEqual((rc, s["status"]), (2, "BLOCKED"))

    def test_422_about_dates_does_not_fall_back(self):
        rc, s, fake = self.run_main({gfw.ENCOUNTER_BASES[0]: (422, "start-date must be before end-date")})
        self.assertEqual(s["datasets"]["encounters"]["status"], "error")
        self.assertFalse(any(gfw.ENCOUNTER_BASES[1] in u for u in fake.urls))

    def test_422_unknown_dataset_falls_back(self):
        rc, s, _ = self.run_main({gfw.ENCOUNTER_BASES[0]: (422, "Dataset public-global-encounters-events:v5.0 not found")})
        self.assertEqual((rc, s["status"]), (0, "ok"))

    def test_400_echoing_datasets_param_does_not_fall_back(self):
        rc, s, fake = self.run_main({gfw.ENCOUNTER_BASES[0]: (400, "datasets[0]: limit must be <= 100")})
        self.assertFalse(any(gfw.ENCOUNTER_BASES[1] in u for u in fake.urls))

    def test_full_walk_stopped_by_cap_is_partial(self):
        # page size 1, cap 1 page, total 2: the walk cannot finish
        rc, s, _ = self.run_main({}, "--page-size", "1", "--max-pages", "1")
        self.assertEqual((rc, s["status"], s["datasets"]["gaps"]["status"]), (1, "partial", "capped"))

    def test_raw_cache_is_per_run(self):
        rc, s, _ = self.run_main({})
        name = s["datasets"]["gaps"]["raw_cache"]
        self.assertRegex(name, r"^gaps\.entries_\d{8}T\d{6}Z\.json$")
        self.assertTrue((pathlib.Path(self.tmp.name) / name).exists())

    def test_unexpected_failure_still_writes_summary(self):
        self.noaa_day()
        with mock.patch.object(probe, "noaa_presence", side_effect=RuntimeError("decoder died")):
            rc, s, _ = self.run_main({})
        self.assertEqual((rc, s["status"]), (1, "error"))
        self.assertIn("decoder died", s["errors"][-1])

    def test_membership_without_all_noaa_days_is_not_ok(self):
        rc, s, _ = self.run_main({}, eez="8456")             # US-tagged events, no NOAA files
        g = s["datasets"]["gaps"]["gfw_to_noaa"]
        self.assertEqual((rc, s["status"], g["status"]), (1, "partial", "incomplete"))

    def test_membership_with_all_noaa_days_is_ok(self):
        self.noaa_day()
        rc, s, _ = self.run_main({}, eez="8456")
        self.assertEqual((rc, s["status"], s["datasets"]["gaps"]["gfw_to_noaa"]["status"]),
                         (0, "ok", "ok"))

    def test_no_us_events_needs_no_noaa_file(self):
        rc, s, _ = self.run_main({})                          # 8404 only: nothing to check
        self.assertEqual((rc, s["status"]), (0, "ok"))

    def test_capped_identity_search_is_not_ok(self):
        self.noaa_day()
        rc, s, _ = self.run_main({gfw.VESSEL_IDENTITY_BASE: "capped"},
                                 sample=["111111111"], sample_n="1")
        n = s["noaa_to_gfw"]
        self.assertEqual((rc, s["status"], n["status"], n["inconclusive_search_capped"]),
                         (1, "partial", "partial", 1))

    def test_malformed_identity_record_is_a_search_error(self):
        self.noaa_day()
        rc, s, _ = self.run_main({gfw.VESSEL_IDENTITY_BASE: "bad_sri"},
                                 sample=["111111111", "222222222"], sample_n="2")
        n = s["noaa_to_gfw"]
        self.assertEqual((rc, n["status"], n["search_error"]), (1, "error", 2))
        self.assertEqual(s["datasets"]["gaps"]["status"], "ok")

    def test_short_identity_sample_is_not_ok(self):
        self.noaa_day()
        rc, s, _ = self.run_main({}, sample=["111111111"], sample_n="2")
        self.assertEqual((rc, s["status"], s["noaa_to_gfw"]["status"]), (1, "partial", "partial"))
        self.assertEqual((s["noaa_to_gfw"]["requested"], s["noaa_to_gfw"]["sampled"]), (2, 1))

    def test_version_source_recorded(self):
        rc, s, _ = self.run_main({})
        self.assertEqual(s["dataset_version_source"], "--version")

    def test_bad_tiny_start_rejected_cleanly(self):
        with mock.patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit) as cm:
            probe.main(["--tiny", "--start", "2024-13-01"])
        self.assertEqual(cm.exception.code, 2)

    def test_unreadable_config_version_rejected_cleanly(self):
        with mock.patch.object(probe, "configured_version", side_effect=ValueError("not set")), \
             mock.patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit) as cm:
            probe.main(["--sample-mmsis", "0"])
        self.assertEqual(cm.exception.code, 2)

    def test_write_new_never_overwrites(self):
        f = pathlib.Path(self.tmp.name) / "raw.json"
        self.assertEqual(probe._write_new(f, "a"), f)
        g = probe._write_new(f, "b")
        self.assertNotEqual(g, f)
        self.assertEqual((f.read_text(), g.read_text()), ("a", "b"))

    def test_abbreviated_flags_rejected(self):
        with mock.patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit):
            probe.main(["--tiny", "--page", "100"])

    def test_empty_dataset_list_rejected(self):
        with mock.patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit):
            probe.main(["--datasets", ",", "--sample-mmsis", "0"])

    def test_success_is_ok(self):
        rc, s, _ = self.run_main({})
        self.assertEqual((rc, s["status"]), (0, "ok"))
        self.assertEqual(s["datasets"]["gaps"]["pagination_checks"]["checks_enforced"],
                         list(gfw.EVENT_WALK_CHECKS) + [gfw.IDENTITY_CHECK])
        self.assertIn("Alaska", s["us_eez_scope"])
        self.assertEqual(s["client_commit"], "x")

    def test_all_404_is_error(self):
        rc, s, _ = self.run_main({gfw.GAPS_BASE: 404, **{b: 404 for b in gfw.ENCOUNTER_BASES}})
        self.assertEqual((rc, s["status"]), (1, "error"))
        self.assertEqual(s["datasets"]["gaps"]["status"], "error")

    def test_gaps_400_is_partial(self):
        rc, s, fake = self.run_main({gfw.GAPS_BASE: 400})
        self.assertEqual((rc, s["status"]), (1, "partial"))
        self.assertEqual(s["datasets"]["encounters"]["status"], "ok")
        self.assertEqual(sum(gfw.GAPS_BASE in u for u in fake.urls), 1)

    def test_encounters_fallback_on_unknown_dataset(self):
        rc, s, _ = self.run_main({gfw.ENCOUNTER_BASES[0]: 404})
        self.assertEqual((rc, s["status"]), (0, "ok"))
        self.assertEqual(len(s["datasets"]["encounters"]["fallback_attempts"]), 1)

    def test_timeout_writes_error_summary(self):
        rc, s, _ = self.run_main({gfw.GAPS_BASE: "timeout"})
        self.assertEqual((rc, s["status"]), (1, "partial"))
        self.assertIn("network error", s["datasets"]["gaps"]["error"])

    def test_other_version_suffix_rejected(self):
        with mock.patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit):
            probe.main(["--datasets", "public-global-gaps-events:v4.0", "--version", "v5.0",
                        "--summary", str(pathlib.Path(self.tmp.name) / "x.json")])

    def test_tiny_clash_detected_from_argv_even_at_default_value(self):
        def no_network(*a, **k):
            raise AssertionError("clash check must stop before any request")
        with mock.patch("urllib.request.urlopen", no_network), \
             mock.patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit):
            probe.main(["--tiny", "--page-size", "100"])

    def test_summary_never_overwritten(self):
        out = pathlib.Path(self.tmp.name) / "fixed.json"
        out.write_text("{}")
        fake = FakeGFW({})
        self.addCleanup(lambda: self.assertEqual(fake.urls, []))   # refused before any request
        with mock.patch("urllib.request.urlopen", fake), \
             mock.patch("sys.stdout", io.StringIO()), mock.patch("sys.stderr", io.StringIO()):
            rc = probe.main(["--summary", str(out), "--cache-dir", self.tmp.name, "--raw-dir",
                             self.tmp.name, "--sample-mmsis", "0", "--datasets", "gaps",
                             "--version", "v5.0"])
        self.assertEqual((rc, out.read_text()), (1, "{}"))

    def test_default_summary_path_is_timestamped(self):
        self.assertTrue(probe.default_summary_path(True, "20261207T000000Z").name
                        .startswith("summary_tiny_20261207T000000Z"))


class TestEdgeCases(unittest.TestCase):
    def rec(self, a, b):
        return [{"selfReportedInfo": [{"ssvid": "1", "transmissionDateFrom": a,
                                                  "transmissionDateTo": b}]}]

    def test_inverted_range_is_undated(self):
        r = self.rec("2024-02-01 00:00:00 UTC", "2023-01-01 00:00:00 UTC")
        self.assertEqual(gfw.dated_identity_match(r, "1", "2024-01-01", "2024-01-02"), "ssvid_undated")

    def test_ending_exactly_at_window_start_is_outside(self):
        r = self.rec("2023-01-01 00:00:00 UTC", "2024-01-01 00:00:00 UTC")
        self.assertEqual(gfw.dated_identity_match(r, "1", "2024-01-01", "2024-01-02"),
                         "ssvid_outside_window")

    def test_window_position_uses_utc(self):
        e = {"start": "2023-12-31T20:00:00-05:00", "end": "2024-01-01T03:00:00Z"}
        self.assertEqual(gfw.window_position(e, "2024-01-01", "2024-01-02"), "starts_inside")
        e = {"start": "2023-12-31T20:00:00Z", "end": "2024-01-01T03:00:00Z"}
        self.assertEqual(gfw.window_position(e, "2024-01-01", "2024-01-02"), "ended_inside")
        self.assertEqual(gfw.window_position({"start": "2024-01-01"}, "2024-01-01", "2024-01-02"),
                         "time_unparseable")
        e = {"start": "2024-01-01T05:00:00Z", "end": "2024-01-01T01:00:00Z"}
        self.assertEqual(gfw.window_position(e, "2024-01-01", "2024-01-02"), "time_inverted")

    def test_unique_ids_ignore_missing(self):
        r = {"dataset": "d", "versions": [], "total": 4, "pages": 1, "complete": True,
             "duplicate_ids": 1, "missing_ids": 2,
             "entries": [{"id": "a"}, {"id": "a"}, {"id": ""}, {}]}
        s = probe.summarize(r, probe.DEFAULT_EEZ, "2024-01-01", "2024-01-02")
        self.assertEqual((s["unique_ids"], s["duplicate_ids"], s["missing_ids"]), (1, 1, 2))
        self.assertEqual(s["unique_ids"] + s["duplicate_ids"] + s["missing_ids"], s["fetched"])


class TestDuplicatesAndMissing(unittest.TestCase):
    def test_event_walk_counts_missing_and_duplicate_ids(self):
        ds = "public-global-gaps-events:v5.0"
        page = {"entries": [{"id": "a"}, {"id": "a"}, {"id": ""}, {}], "total": 4, "limit": 100,
                "offset": 0, "nextOffset": None, "metadata": {"datasets": [ds]}}
        r = gfw.fetch_all("t", ds, "2024-01-01", "2024-01-02", 100, 5, expected_version="v5.0",
                          opener=lambda req, timeout=None: _Resp(page))
        self.assertEqual((r["duplicate_ids"], r["missing_ids"]), (1, 2))

    def test_vessel_search_reports_duplicate_entries(self):
        ds = "public-global-vessel-identity:v5.0"
        e = {"id": "v1", "selfReportedInfo": [{"ssvid": "1"}]}
        page = {"entries": [e, dict(e)], "total": 2, "since": None, "metadata": {"datasets": [ds]}}
        r = gfw.search_vessel_all("t", "1", ds, expected_version="v5.0",
                                  opener=lambda req, timeout=None: _Resp(page))
        self.assertEqual(r["duplicate_entries"], 1)
        self.assertIn("no_repeated_cursor", r["checks_enforced"])


class TestPerPageChecks(unittest.TestCase):
    def pages(self, *payloads):
        it = iter(payloads)
        return lambda req, timeout=None: _Resp(next(it))

    def test_event_page_without_dataset_metadata_fails(self):
        ds = "public-global-gaps-events:v5.0"
        op = self.pages(
            {"entries": [{"id": "a"}], "total": 2, "offset": 0, "nextOffset": 1,
             "metadata": {"datasets": [ds]}},
            {"entries": [{"id": "b"}], "total": 2, "offset": 1, "nextOffset": None})
        with self.assertRaises(gfw.GFWError):
            gfw.fetch_all("t", ds, "2024-01-01", "2024-01-02", 1, 5, expected_version="v5.0", opener=op)

    def test_search_page_without_dataset_metadata_fails(self):
        ds = "public-global-vessel-identity:v5.0"
        op = self.pages(
            {"entries": [{"id": "a"}], "total": 2, "since": "c1", "metadata": {"datasets": [ds]}},
            {"entries": [{"id": "b"}], "total": 2, "since": None})
        with self.assertRaises(gfw.GFWError):
            gfw.search_vessel_all("t", "1", ds, expected_version="v5.0", opener=op)

    def test_search_running_count_above_total_fails(self):
        ds = "public-global-vessel-identity:v5.0"
        op = self.pages({"entries": [{"id": "a"}, {"id": "b"}, {"id": "c"}], "total": 1,
                         "since": "c1", "metadata": {"datasets": [ds]}})
        with self.assertRaises(gfw.GFWError):
            gfw.search_vessel_all("t", "1", ds, expected_version="v5.0", max_pages=1, opener=op)


class TestMalformedShapes(unittest.TestCase):
    def test_non_string_dataset_entry_fails(self):
        with self.assertRaises(gfw.GFWError):
            gfw.dataset_versions({"metadata": {"datasets": [{"id": "x:v4.0"}]}},
                                 {"x-datasets": "public-global-gaps-events:v5.0"})

    def test_non_list_datasets_fails(self):
        with self.assertRaises(gfw.GFWError):
            gfw.dataset_versions({"metadata": {"datasets": "public-global-gaps-events:v5.0"}})

    def test_non_string_cursor_fails(self):
        ds = "public-global-vessel-identity:v5.0"
        op = lambda req, timeout=None: _Resp({"entries": [{"id": "a"}], "total": 2,
                                              "since": {"x": 1}, "metadata": {"datasets": [ds]}})
        with self.assertRaises(gfw.GFWError):
            gfw.search_vessel_all("t", "1", ds, expected_version="v5.0", opener=op)

    def test_non_list_self_reported_info_fails(self):
        with self.assertRaises(gfw.GFWError):
            gfw.dated_identity_match([{"selfReportedInfo": {"ssvid": "1"}}], "1",
                                     "2024-01-01", "2024-01-02")

    def test_bad_sizes_rejected(self):
        for args in (["--max-pages", "0"], ["--page-size", "0"], ["--sample-mmsis", "-1"]):
            with mock.patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit) as cm:
                probe.main(args)
            self.assertEqual(cm.exception.code, 2)


class TestAcceptanceEvidence(unittest.TestCase):
    """The committed GS-04 acceptance summary is the run's own artifact, byte for byte, and
    says what docs/gfw_probe.md says it says."""
    PATH = pathlib.Path(__file__).resolve().parents[1] / "docs/gfw_probe_acceptance_summary.json"
    SHA256 = "166953b180a4713d903cbd5d47ea61611fca91580fefa9341fce388dc2071279"

    def setUp(self):
        self.raw = self.PATH.read_bytes()
        self.s = json.loads(self.raw)

    def test_hash_pinned(self):
        import hashlib
        self.assertEqual(hashlib.sha256(self.raw).hexdigest(), self.SHA256)

    def test_run_provenance_and_status(self):
        s = self.s
        self.assertEqual((s["probe"], s["mode"], s["status"], s["errors"], s["blocked_reason"]),
                         ("GS-04", "tiny", "ok", [], None))
        self.assertTrue(s["client_commit"].startswith("c8f88d3"))
        self.assertIs(s["client_dirty"], False)
        self.assertEqual((s["dataset_version_pinned"], s["dataset_version_source"]),
                         ("v5.0", "configs/config.yaml"))
        self.assertEqual(s["window"], {"start": "2024-01-01", "end_exclusive": "2024-01-02"})
        self.assertEqual((s["page_size"], s["max_pages"]), (2, 3))

    def test_datasets(self):
        want = {"gaps": ("public-global-gaps-events:v5.0", 8711),
                "encounters": ("public-global-encounters-events:v5.0", 3082)}
        self.assertEqual(set(self.s["datasets"]), set(want))
        for name, (ident, total) in want.items():
            d = self.s["datasets"][name]
            self.assertEqual(d["status"], "ok")
            self.assertEqual(d["dataset_requested"], ident)
            self.assertEqual(d["dataset_versions"], [ident])
            self.assertEqual(d["pagination_checks"]["versions_reported"], [ident])
            self.assertEqual((d["total_reported"], d["fetched"], d["unique_ids"],
                              d["duplicate_ids"], d["missing_ids"], d["pages"]),
                             (total, 6, 6, 0, 0, 3))
            self.assertIs(d["pagination_complete"], False)       # bounded sample, by design
            self.assertEqual(d["pagination_checks"]["checks_enforced"],
                             list(gfw.EVENT_WALK_CHECKS) + [gfw.IDENTITY_CHECK])
            self.assertEqual(d["fallback_attempts"], [])
            self.assertEqual(d["in_us_eez"], 0)
            self.assertEqual(d["gfw_to_noaa"]["status"], "ok")

    def test_identity_sample(self):
        n = self.s["noaa_to_gfw"]
        self.assertEqual((n["status"], n["requested"], n["sampled"], n["dated_match"],
                          n["ssvid_outside_window"], n["ssvid_undated"],
                          n["no_ssvid_match_after_full_search"], n["inconclusive_search_capped"],
                          n["search_error"], n["duplicate_entries"]),
                         ("ok", 5, 5, 5, 0, 0, 0, 0, 0, 0))
        self.assertEqual(n["identity_versions_reported"], ["public-global-vessel-identity:v5.0"])
        self.assertEqual(n["identity_deprecation_headers"], [])
        self.assertEqual(n["checks_enforced"], list(gfw.SEARCH_WALK_CHECKS) + [gfw.IDENTITY_CHECK])

    def test_identifier_free(self):
        import re
        text = self.raw.decode()
        self.assertIsNone(re.search(r"\b\d{9}\b", text), "9-digit number (MMSI?) in summary")
        for key in ("entries", "ssvid", "token", "Authorization"):
            self.assertNotIn(f'"{key}"', text)


if __name__ == "__main__":
    unittest.main()
