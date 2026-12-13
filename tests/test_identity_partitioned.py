"""GS-08 full-day path: bucket by MMSI on disk, check one bucket at a time.

Every GS-05 grouping (exact raw tuple, same MMSI/second) and every GS-08 check is per
MMSI, so the partitioned run must equal one in-memory pass for any bucket count.
"""
import sys
import tempfile
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.detectors.identity_evidence import (  # noqa: E402
    IdentityParams, check_identity_evidence, static_identity_report)
from ghost_ships.ingest.validation import HEADER  # noqa: E402
from ghost_ships.lake.bronze import adapt_row  # noqa: E402
from ghost_ships.lake.views import project_evidence  # noqa: E402

DAY = "2024-01-02"
SHA = "a" * 64
SNAPSHOT = "b" * 64
FILE = f"ais-{DAY}.csv.zst"
NY, FAR = (-73.8, 40.5), (-70.9, 42.3)
PARAMS = IdentityParams(review_max_knots=50.0, clock_tolerance_s=1.0, clone_window_s=600.0,
                        clone_min_sep_m=50_000.0, clone_min_track_fixes=3,
                        clone_min_alternations=2, episode_max_gap_s=600.0)


def row(mmsi, time, lonlat, **extra):
    raw = {k: "" for k in HEADER}
    raw.update(mmsi=mmsi, base_date_time=f"{DAY} {time}", longitude=repr(lonlat[0]),
               latitude=repr(lonlat[1]), sog="0.0", transceiver="A")
    raw.update(extra)
    return [raw[k] for k in HEADER]


def fixture():
    fields = []
    # vessel 1: alternating persistent tracks
    fields += [row("368000001", f"00:{2 * i:02d}:00", NY if i % 2 == 0 else FAR) for i in range(8)]
    # vessel 2: exact duplicate, mixed duplicate + conflict, bad fix, name variants
    fields += [row("368000002", "00:00:00", NY, vessel_name="SEA STAR"),
               row("368000002", "00:00:00", NY, vessel_name="SEA STAR"),
               row("368000002", "00:01:00", NY, vessel_name="sea  star"),
               row("368000002", "00:01:00", NY, vessel_name="sea  star"),
               row("368000002", "00:01:00", FAR),
               row("368000002", "00:02:00", NY), row("368000002", "00:03:00", FAR),
               row("368000002", "00:04:00", NY), row("368000002", "00:05:00", NY)]
    # vessel 3: clock jitter; vessel 4: invalid coordinate receipt; vessel 5: one report
    fields += [row("368000003", "00:00:00", NY),
               row("368000003", "00:00:01", (NY[0], NY[1] + 0.00036))]
    fields += [row("368000004", "00:00:00", NY), row("368000004", "00:01:00", (181.0, 91.0))]
    fields += [row("368000005", "00:00:00", FAR)]
    # vessel 6: the PR #39 review case, a far-away return 23 h later (separate episode) --
    # the whole pattern stood on its own inside episode 0, so this is no longer a split
    fields += [row("368000006", t, p) for t, p in (
        ("00:00:00", NY), ("00:01:00", NY), ("00:02:00", NY), ("00:03:00", FAR),
        ("00:04:00", FAR), ("00:05:00", FAR), ("23:00:00", NY))]
    # vessel 7: a genuine load-bearing split -- NY, long silence, FAR, long silence, NY --
    # each episode has one track, so the gap is what supplies the second substantial track
    fields += [row("368000007", t, NY) for t in ("00:00:00", "00:01:00", "00:02:00")]
    fields += [row("368000007", t, FAR) for t in ("00:40:00", "00:41:00", "00:42:00")]
    fields += [row("368000007", t, NY) for t in ("01:20:00", "01:21:00", "01:22:00")]
    records = [adapt_row(f, source_date=DAY, source_sha256=SHA, ordinal=i)
               for i, f in enumerate(fields, 1)]
    n = len(records)
    records.append(adapt_row(["x"], source_date=DAY, source_sha256=SHA, ordinal=n + 1))
    records.append(adapt_row(row("12", "00:00:00", NY), source_date=DAY,
                             source_sha256=SHA, ordinal=n + 2))
    return records


def single_pass(records, window=None):
    proj = project_evidence(records, source_date=DAY, source_sha256=SHA, source_file=FILE,
                            source_snapshot=SNAPSHOT, max_records=len(records))
    return (proj["counts"],
            check_identity_evidence(proj["positions"], PARAMS, max_records=len(records),
                                    window=window),
            static_identity_report(proj["bronze"], churn_enabled=False, churn_max_identities=5))


def partitioned(records, workdir, n_buckets, max_bucket_records=10_000, window=None):
    from ghost_ships.detectors.identity_partitioned import check_partitioned, partition_records
    summary = partition_records(iter(records), workdir, n_buckets=n_buckets,
                                source_date=DAY, source_sha256=SHA)
    result = check_partitioned(workdir, n_buckets=n_buckets, params=PARAMS, source_date=DAY,
                               source_sha256=SHA, source_file=FILE,
                               source_snapshot=SNAPSHOT,
                               max_bucket_records=max_bucket_records,
                               churn_enabled=False, churn_max_identities=5,
                               window=window)
    return summary, result


class TestPartitionedParity(unittest.TestCase):
    def test_any_bucket_count_equals_one_pass(self):
        records = fixture()
        counts, identity, static = single_pass(records)
        self.assertGreater(identity["counts"]["persistent_candidates"], 0)
        self.assertGreater(identity["counts"]["duplicate_groups_in_conflict"], 0)
        self.assertGreater(identity["counts"]["edges_clock_sensitive"], 0)
        self.assertGreater(identity["counts"]["episodes"], identity["counts"]["mmsis"])
        self.assertGreater(identity["counts"]["split_patterns"], 0)  # vessel 7, genuine split
        for n in (1, 2, 3, 7):
            with self.subTest(buckets=n), tempfile.TemporaryDirectory() as tmp:
                summary, result = partitioned(records, Path(tmp), n)
                self.assertEqual(result["identity"], identity)
                self.assertEqual(result["static"], static)
                self.assertEqual(result["projection_counts"], counts)
                self.assertEqual(sum(summary["bucket_rows"]), counts["bronze"])

    def test_window_censoring_and_event_ids_survive_partitioning(self):
        records = fixture()
        window = (f"{DAY}T00:00:00Z", f"{DAY}T23:59:59Z")
        _, identity, _ = single_pass(records, window)
        self.assertTrue(identity["window"]["evaluated"])
        self.assertGreater(identity["counts"]["episodes_left_censored"], 0)
        for n in (1, 3, 7):
            with self.subTest(buckets=n), tempfile.TemporaryDirectory() as tmp:
                _, result = partitioned(records, Path(tmp), n, window=window)
                self.assertEqual(result["identity"], identity)

    def test_quarantine_is_counted_with_reasons_and_rows_conserve(self):
        with tempfile.TemporaryDirectory() as tmp:
            summary, result = partitioned(fixture(), Path(tmp), 3)
        self.assertEqual(summary["quarantine_reasons"],
                         {"unusable_receipt": 1, "wrong_field_count": 1})
        c = result["projection_counts"]
        self.assertEqual(c["raw"], c["bronze"] + c["quarantine"])
        self.assertEqual(c["bronze"], c["heard_at"])

    def test_oversized_bucket_fails_without_partial_result(self):
        with tempfile.TemporaryDirectory() as tmp, self.assertRaisesRegex(ValueError, "bucket"):
            partitioned(fixture(), Path(tmp), 1, max_bucket_records=3)

    def test_oversized_bucket_parse_stops_before_reading_the_whole_file(self):
        # Review of c92b9fd: _read_bucket used to gzip-decompress and .read() the whole
        # bucket into one string before checking max_bucket_records, so an oversized bucket
        # was fully materialized in memory regardless of the limit. Instrument every
        # character pulled from the parse pass's text handle (both .read() and iteration,
        # so a regression back to a single whole-file .read() is caught either way) and
        # confirm it stops far short of the bucket's full content (1,798 chars / 29 bronze
        # rows here) -- within a couple of rows' worth of the limit, not the whole bucket.
        import gzip
        from unittest import mock
        from ghost_ships.detectors import identity_partitioned as mod
        from ghost_ships.detectors.identity_partitioned import (
            check_partitioned, partition_records)

        chars_read = [0]

        class _CountingText:
            def __init__(self, fh):
                self._fh = fh

            def __iter__(self):
                return self

            def __next__(self):
                line = next(self._fh)
                chars_read[0] += len(line)
                return line

            def read(self, *a, **kw):
                data = self._fh.read(*a, **kw)
                chars_read[0] += len(data)
                return data

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return self._fh.__exit__(*exc)

        real_open = gzip.open

        def counting_open(path, mode="rb", **kw):
            fh = real_open(path, mode, **kw)
            return _CountingText(fh) if mode == "rt" else fh

        with tempfile.TemporaryDirectory() as tmp:
            partition_records(iter(fixture()), Path(tmp), n_buckets=1, source_date=DAY,
                              source_sha256=SHA)
            with mock.patch.object(mod, "gzip") as mock_gzip:
                mock_gzip.open.side_effect = counting_open
                with self.assertRaisesRegex(ValueError, "max_bucket_records"):
                    check_partitioned(Path(tmp), n_buckets=1, params=PARAMS, source_date=DAY,
                                      source_sha256=SHA, source_file=FILE,
                                      source_snapshot=SNAPSHOT, max_bucket_records=2,
                                      churn_enabled=False, churn_max_identities=5)
        # 3 rows (the limit of 2 plus the one that overflows it) run about 180 chars; a
        # whole-file .read() would pull all 1,798. A generous but discriminating bound:
        self.assertLess(chars_read[0], 500)

    def test_foreign_provenance_is_rejected(self):
        from ghost_ships.detectors.identity_partitioned import partition_records
        other = adapt_row(row("368000001", "00:00:00", NY), source_date=DAY,
                          source_sha256="c" * 64, ordinal=1)
        with tempfile.TemporaryDirectory() as tmp, self.assertRaisesRegex(ValueError, "provenance"):
            partition_records(iter([other]), Path(tmp), n_buckets=2, source_date=DAY,
                              source_sha256=SHA)

    def test_stale_buckets_are_refused(self):
        from ghost_ships.detectors.identity_partitioned import partition_records
        with tempfile.TemporaryDirectory() as tmp:
            partition_records(iter(fixture()), Path(tmp), n_buckets=2, source_date=DAY,
                              source_sha256=SHA)
            with self.assertRaisesRegex(ValueError, "empty"):
                partition_records(iter(fixture()), Path(tmp), n_buckets=2, source_date=DAY,
                                  source_sha256=SHA)

    def test_tampered_bucket_is_detected(self):
        import gzip
        from ghost_ships.detectors.identity_partitioned import check_partitioned
        with tempfile.TemporaryDirectory() as tmp:
            partitioned(fixture(), Path(tmp), 1)
            bucket = Path(tmp) / "bucket-00000.csv.gz"
            lines = gzip.open(bucket, "rt").read().splitlines(True)
            with gzip.open(bucket, "wt") as fh:
                fh.writelines(lines[:-1])
            # A dropped line changes both the row count and the content hash; either check
            # alone would catch it, so this just confirms the run still fails closed.
            with self.assertRaisesRegex(ValueError, "hash mismatch"):
                check_partitioned(Path(tmp), n_buckets=1, params=PARAMS, source_date=DAY,
                                  source_sha256=SHA, source_file=FILE,
                                  source_snapshot=SNAPSHOT, max_bucket_records=100,
                                  churn_enabled=False, churn_max_identities=5)

    def test_equal_count_tamper_is_detected_by_content_hash(self):
        # Review of PR #39's full-day follow-up: a bucket edit that keeps the same number
        # of rows (here, a coordinate changed in place) must still be caught. The row-count
        # check alone would miss this; only the per-bucket content hash catches it.
        import gzip
        from ghost_ships.detectors.identity_partitioned import check_partitioned
        with tempfile.TemporaryDirectory() as tmp:
            partitioned(fixture(), Path(tmp), 1)
            bucket = Path(tmp) / "bucket-00000.csv.gz"
            lines = gzip.open(bucket, "rt").read().splitlines(True)
            self.assertIn("40.5", lines[0])
            lines[0] = lines[0].replace("40.5", "41.5")
            with gzip.open(bucket, "wt") as fh:
                fh.writelines(lines)
            with self.assertRaisesRegex(ValueError, "hash mismatch"):
                check_partitioned(Path(tmp), n_buckets=1, params=PARAMS, source_date=DAY,
                                  source_sha256=SHA, source_file=FILE,
                                  source_snapshot=SNAPSHOT, max_bucket_records=100,
                                  churn_enabled=False, churn_max_identities=5)

    def test_bucket_hash_is_salted_with_provenance(self):
        # Two runs over identical row content but a different declared source_sha256 must
        # not share a bucket hash: a bucket cannot be replayed under a different archive.
        from ghost_ships.detectors.identity_partitioned import partition_records
        same_rows = [row("368000001", "00:00:00", NY), row("368000001", "00:01:00", FAR)]
        with tempfile.TemporaryDirectory() as a, tempfile.TemporaryDirectory() as b:
            recs1 = [adapt_row(f, source_date=DAY, source_sha256=SHA, ordinal=i)
                    for i, f in enumerate(same_rows, 1)]
            recs2 = [adapt_row(f, source_date=DAY, source_sha256="c" * 64, ordinal=i)
                    for i, f in enumerate(same_rows, 1)]
            s1 = partition_records(iter(recs1), Path(a), n_buckets=1, source_date=DAY,
                                   source_sha256=SHA)
            s2 = partition_records(iter(recs2), Path(b), n_buckets=1, source_date=DAY,
                                   source_sha256="c" * 64)
            self.assertNotEqual(s1["bucket_sha256"], s2["bucket_sha256"])

    def test_bucket_assignment_is_stable(self):
        from ghost_ships.detectors.identity_partitioned import bucket_of
        self.assertEqual(bucket_of("368000001", 7), bucket_of("368000001", 7))
        self.assertTrue(all(0 <= bucket_of(f"36800000{i}", 5) < 5 for i in range(10)))


if __name__ == "__main__":
    unittest.main()
