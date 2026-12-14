"""Narrow December 2023 baseline source contract; no NOAA downloads."""
import csv
import io
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

from ghost_ships.ingest import download as dl
from ghost_ships.ingest.validation import HEADER
from ghost_ships.lake.source import verify_input_set
from test_ingest import opener_for


class SourceDates(unittest.TestCase):
    def test_committed_listing_and_prefix_probe_are_bounded_and_reconcilable(self):
        docs = Path(__file__).resolve().parents[1] / "docs"
        listing = json.loads((docs / "noaa_listing_snapshot_2023_12.json").read_text())
        probe = json.loads((docs / "gs14_dec2023_prefix_probe.json").read_text())
        expected = [f"ais-2023-12-{d:02d}.csv.zst" for d in range(1, 32)]
        self.assertEqual(listing["files"], expected)
        self.assertEqual(listing["count"], len(expected))
        self.assertEqual((listing["approved_baseline_start"], listing["approved_baseline_end"]),
                         ("2023-12-04", "2023-12-31"))
        self.assertEqual(set(probe["files"]), {expected[3], expected[-1]})
        for name, row in probe["files"].items():
            self.assertEqual(row["http_status"], 206)
            self.assertEqual(row["range"], "bytes=0-1048575")
            self.assertEqual(row["compressed_prefix_bytes"], 1048576)
            self.assertGreater(row["complete_rows_scanned"], 0)
            self.assertEqual(row["etag"], listing["head_samples"][name]["etag"])
            self.assertTrue(all(v["sentinel"] == 0 for v in row["field_counts"].values()))

    def test_only_january_baseline_and_2024_have_canonical_urls(self):
        for date in ("2023-12-04", "2023-12-31", "2024-01-01", "2024-02-29", "2024-12-31"):
            with self.subTest(date=date):
                self.assertEqual(dl.file_name(date), f"ais-{date}.csv.zst")
                self.assertEqual(dl.file_url(date),
                                 f"https://noaaocm.blob.core.windows.net/ais/csv2/csv{date[:4]}/ais-{date}.csv.zst")
        self.assertEqual(len(dl.year_dates()), 366)

    def test_adjacent_and_malformed_dates_are_refused_by_both_apis(self):
        for date in ("2023-12-03", "2023-11-30", "2023-12-32", "2024-00-01", "2024-02-30",
                     "2025-01-01", "2023-12-4", "2023-12-04/../x", " 2023-12-04", None, 20231204):
            for fn in (dl.file_name, dl.file_url):
                with self.subTest(date=date, fn=fn.__name__), self.assertRaises(ValueError):
                    fn(date)
        with self.assertRaises(ValueError):
            dl.year_dates(2023)

    def test_planner_uses_2023_url_without_fetching_bodies(self):
        seen = []
        def opener(req, timeout=None):
            seen.append((req.get_method(), req.full_url))
            return opener_for(b"x")(req, timeout)
        plan = dl.plan(["2023-12-04", "2024-01-01"], 1, opener=opener)
        self.assertEqual(plan["total_bytes"], 2)
        self.assertEqual(seen, [("HEAD", dl.file_url("2023-12-04")),
                                ("HEAD", dl.file_url("2024-01-01"))])


@unittest.skipUnless(shutil.which("zstd"), "external integration requires zstd")
class CrossYearManifest(unittest.TestCase):
    def test_fetch_and_verify_2023_baseline_with_exact_manifest_url(self):
        date = "2023-12-04"
        raw = {k: "" for k in HEADER}
        raw.update(mmsi="123456789", base_date_time=f"{date} 00:00:00",
                   longitude="-94.8712", latitude="29.37603", sog="0.0", transceiver="A")
        buf = io.StringIO(newline="")
        writer = csv.writer(buf)
        writer.writerow(HEADER)
        writer.writerow([raw[k] for k in HEADER])
        compressed = subprocess.run(["zstd", "-q", "-c"], input=buf.getvalue().encode(),
                                    capture_output=True, check=True).stdout
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            rec = dl.fetch_one(date, root, opener=opener_for(compressed), sleep=lambda _: None)
            self.assertEqual(rec.status, "complete", rec.error)
            self.assertEqual(rec.url, dl.file_url(date))
            verified = verify_input_set(root, [date])
            self.assertEqual(verified["row_counts"], {date: 1})
            manifest = root / "_manifest.jsonl"
            row = json.loads(manifest.read_text())
            for foreign in (dl.file_url("2024-01-01"),
                            dl.BASE_URL + dl.file_name(date),
                            "https://example.org/ais-2023-12-04.csv.zst"):
                manifest.write_text(json.dumps({**row, "url": foreign}) + "\n")
                with self.subTest(foreign=foreign), self.assertRaises(ValueError):
                    verify_input_set(root, [date])
