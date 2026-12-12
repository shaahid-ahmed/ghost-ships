"""GS-06 Q1 reader over GS-05 silver/heard_at rows (draft slice, fixtures only).

The silver rows here come from the real GS-05 in-memory path (``bronze.iter_evidence`` then
``views.project_evidence``) over the same synthetic daily files the raw-file Q1 path reads, so
equality is checked against the pilot's own loader and detector, not against a re-statement.
"""
from __future__ import annotations

from collections import Counter
import copy
import csv
import datetime as dt
from importlib.util import find_spec
import hashlib
import io
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.detectors import coverage_gaps as cg  # noqa: E402
from ghost_ships.detectors import q1_pilot as q1  # noqa: E402
from ghost_ships.detectors import q1_silver_input as qs  # noqa: E402
from ghost_ships.ingest.validation import HEADER  # noqa: E402
from ghost_ships.lake.bronze import iter_evidence  # noqa: E402
from ghost_ships.lake.views import project_evidence  # noqa: E402

HAVE_ZSTD = shutil.which("zstd") is not None
HAVE_SPARK = find_spec("pyspark") is not None and shutil.which("java") is not None
REGION = q1.Region("ny_bight", **q1.REGIONS["ny_bight"], margin_km=10.0)
CFG = q1.load_thresholds(ROOT / "configs/config.yaml")
EVAL = "2024-02-05"
BASELINE = ["2024-01-08", "2024-01-15", "2024-01-22", "2024-01-29"]
DAYS = sorted([EVAL, *BASELINE])
LAT, LON = 40.5, -73.8  # inside the core box
FOCAL = "367000001"
MAX_ROWS = 100_000
OTHER_SNAPSHOT = "c" * 64
_KM_DEG = 111.32
# between the margin width at the box's two latitude edges; the rule uses the poleward one
EDGE_DLON = (REGION.margin_km / (_KM_DEG * math.cos(math.radians(max(abs(REGION.south), abs(REGION.north)))))
             + REGION.margin_km / (_KM_DEG * math.cos(math.radians(min(abs(REGION.south), abs(REGION.north)))))) / 2
PEERS = [f"36{n:07d}" for n in range(1, 10)]


def row(mmsi, ts, lat, lon, name="TEST"):
    r = dict.fromkeys(HEADER, "")
    r.update(mmsi=mmsi, base_date_time=ts, latitude=str(lat), longitude=str(lon), vessel_name=name, sog="0.1")
    return [r[c] for c in HEADER]


def hhmmss(s):
    return f"{s // 3600:02d}:{s % 3600 // 60:02d}:{s % 60:02d}"


def day_rows(day):
    """Rows both paths must read identically: every hazard GS-05 and the pilot agree on."""
    out = []
    for s in range(6 * 3600, 18 * 3600, 300):  # peers near the focal endpoints all day
        for i, p in enumerate(PEERS):
            out.append(row(p, f"{day} {hhmmss(s + i)}", round(LAT + 0.001 * i, 5), round(LON - 0.001 * i, 5)))
    out.append(row("366000001", f"{day} 09:00:00", 30.0, -80.0))  # far away, never focal: dropped
    out.append(row("366000002", f"{day} 09:00:00", 40.15, -73.8))  # margin, not core: kept
    out.append(row("366000003", f"{day} 09:30:00", "", ""))  # unpositioned non-focal: dropped
    out.append(row("012345678", f"{day} 09:40:00", LAT, LON))  # leading-zero MMSI is valid
    if day != EVAL:
        out.append(row(FOCAL, f"{day} 08:00:00", 42.0, -70.0))  # focal vessel, far, baseline day: dropped
    # just inside the margin's west edge, where its width (set by the poleward edge) matters
    mid_lat = round((REGION.south + REGION.north) / 2, 5)
    out.append(row("366000004", f"{day} 09:50:00", mid_lat, round(REGION.west - EDGE_DLON, 6)))
    out.append(row("366000005", f"{day} 09:51:00", REGION.north, REGION.east))  # core corner, inclusive
    if day == EVAL:
        for s in list(range(10 * 3600, 11 * 3600, 60)) + list(range(12 * 3600 + 1800, 13 * 3600, 60)):
            out.append(row(FOCAL, f"{day} {hhmmss(s)}", LAT, LON))  # a 90-minute silence
        out.append(row(FOCAL, f"{day} 05:00:00", 42.0, -70.0))  # focal, far away: kept
        out.append(row("366000002", f"{day} 09:10:00", 42.0, -70.0))  # margin-only vessel, far: dropped
        out.append(row("366000005", f"{day} 09:52:00", 42.0, -70.0))  # corner vessel is focal: kept
        out.append(row(FOCAL, f"{day} 10:30:30", "abc", LON))  # unusable position: heard, kept
        out.append(row(FOCAL, f"{day} 10:31:30", 91.0, LON))  # out-of-range latitude: heard, kept
        out.append(row(FOCAL, f"{day} 10:40:10", LAT, LON, name="SHIP, WITH COMMA"))
        out.append(row(FOCAL, f"{day} 10:40:10", LAT, LON, name="SHIP, WITH COMMA"))  # exact duplicate
        out.append(row(FOCAL, f"{day} 10:41:40", LAT, LON, name="TWO\nLINES"))  # quoted multi-line field
        out.append(row(PEERS[0], f"{day} 10:45:00", LAT, LON))
        out.append(row(PEERS[0], f"{day} 10:45:00", LAT + 0.002, LON))  # same-second conflict
        out.append(row("12345", f"{day} 10:00:00", LAT, LON))  # bad MMSI: neither path
        out.append(row("367000003", f"{day} 25:00:00", 42.0, -70.0))  # bad time, not core: neither
        out.append(row("367000004", "2024-02-06 00:00:01", LAT, LON))  # outside the source day
        out.append(["367000005", f"{day} 10:00:00"])  # short row: neither path
        out.append([])  # blank line
    return out


def write_day(directory: Path, day, rows) -> Path:
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(HEADER)
    w.writerows(rows)
    plain = directory / f"ais-{day}.csv"
    plain.write_text(buf.getvalue())
    out = directory / f"ais-{day}.csv.zst"
    subprocess.run(["zstd", "-q", "-f", "-o", str(out), str(plain)], check=True)
    plain.unlink()
    return out


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def silver_heard_at(path: Path, day: str, snapshot: str) -> list[dict]:
    """GS-05's own projection of one daily file: bronze adapter, then the heard_at view."""
    text = subprocess.run(["zstd", "-q", "-d", "-c", str(path)], check=True, capture_output=True).stdout
    digest = sha(path)
    records = iter_evidence(io.StringIO(text.decode("utf-8"), newline=""), source_date=day, source_sha256=digest)
    return project_evidence(records, source_date=day, source_sha256=digest, source_file=path.name,
                            source_snapshot=snapshot, max_records=1_000_000)["heard_at"]


def key(r):
    return (r.mmsi, r.t, r.lat, r.lon)


class Fixture(unittest.TestCase):
    rows_for = staticmethod(day_rows)

    def setUp(self):
        if not HAVE_ZSTD:
            self.skipTest("zstd not installed")
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.paths = {d: write_day(self.tmp, d, self.rows_for(d)) for d in DAYS}
        self.hashes = {d: sha(p) for d, p in self.paths.items()}
        # same identifier as q1_spark_input.source_snapshot_id (not imported: it needs pyspark)
        self.snapshot = hashlib.sha256(json.dumps(sorted(self.hashes.items())).encode()).hexdigest()
        self.silver = {d: silver_heard_at(p, d, self.snapshot) for d, p in self.paths.items()}

    def raw(self, stats=None):
        return q1.load_receipts_window([self.paths[EVAL]], [self.paths[d] for d in BASELINE], REGION,
                                       {} if stats is None else stats)

    def read(self, rows_by_day=None, stats=None, evals=(EVAL,), baseline=tuple(BASELINE)):
        return qs.receipts_from_heard_at(self.silver if rows_by_day is None else rows_by_day,
                                         REGION, list(evals), list(baseline), max_rows=MAX_ROWS, stats=stats)

    def detect(self, receipts):
        start = q1.epoch(f"{BASELINE[0]} 00:00:00")
        end = q1.epoch(f"{EVAL} 00:00:00") + 86400
        return sorted(cg.detect(receipts, CFG, window_start=start, window_end=end,
                                available_days=set(DAYS), source_snapshot=self.snapshot),
                      key=cg.event_sort_key)


class TestSameAsRawPath(Fixture):
    def test_receipts_are_the_same_multiset(self):
        raw_stats, silver_stats = {}, {}
        raw = self.raw(raw_stats)
        got, sources = self.read(stats=silver_stats)
        self.assertEqual(Counter(map(key, got)), Counter(map(key, raw)))
        self.assertEqual(sources, self.hashes)
        # 367000004 is in the core only on a row dated the next day: the raw first pass counts it
        # as focal, silver never sees it; it has no usable receipt, so the receipts still agree
        self.assertEqual(raw_stats["focal_vessels"] - silver_stats["focal_vessels"], 1)
        # the hazards are really in the input, not silently absent from both sides
        mine = Counter(key(r) for r in got if r.mmsi == FOCAL)
        t = q1.epoch
        self.assertEqual(mine[(FOCAL, t(f"{EVAL} 10:40:10"), LAT, LON)], 2)  # duplicate kept twice
        self.assertIn((FOCAL, t(f"{EVAL} 10:30:30"), None, None), mine)  # heard, no position
        self.assertIn((FOCAL, t(f"{EVAL} 10:31:30"), None, None), mine)
        self.assertIn((FOCAL, t(f"{EVAL} 05:00:00"), 42.0, -70.0), mine)  # far, but focal
        self.assertTrue(any(r.mmsi == "012345678" for r in got))
        self.assertTrue(any(r.mmsi == "366000004" for r in got))  # edge-of-margin peer kept
        self.assertIn(("366000005", t(f"{EVAL} 09:52:00"), 42.0, -70.0), Counter(map(key, got)))
        self.assertNotIn(("366000002", t(f"{EVAL} 09:10:00"), 42.0, -70.0), Counter(map(key, got)))
        self.assertFalse(any(r.mmsi in {"366000001", "366000003", "367000003", "367000004"} for r in got))
        self.assertFalse(any(r.mmsi == FOCAL and q1.epoch(f"{EVAL} 00:00:00") > r.t for r in got))

    def test_events_are_identical(self):
        got, _ = self.read()
        events = self.detect(got)
        self.assertEqual(events, self.detect(self.raw()))
        self.assertTrue(any(e["participants"] == [FOCAL] and e["status"] == "final" for e in events))

    def test_spark_collected_rows_with_datetimes(self):
        """Rows collected from the persisted table carry aware datetimes, not strings."""
        utc = dt.timezone.utc
        rows = {d: [{**r, "event_time_utc": dt.datetime.strptime(r["event_time_utc"], "%Y-%m-%dT%H:%M:%SZ")
                     .replace(tzinfo=utc)} for r in rs] for d, rs in self.silver.items()}
        a, _ = self.read(rows)
        b, _ = self.read()
        self.assertEqual(Counter(map(key, a)), Counter(map(key, b)))

    def test_stats_count_rows(self):
        stats = {}
        got, _ = self.read(stats=stats)
        self.assertEqual(sum(v["rows_kept"] for v in stats["days"].values()), len(got))
        self.assertEqual({d: v["heard_at_rows"] for d, v in stats["days"].items()},
                         {d: len(rs) for d, rs in self.silver.items()})


def rows_with_differences(day):
    out = day_rows(day)
    if day == EVAL:
        out.append(row("367000010", f"{day} 11:00:00", " 40.5", LON))  # spaced coordinate, in the core
        out.append(row("367000011", f"{day} 25:00:00", LAT, LON))  # core only through a bad time
        out.append(row("367000011", f"{day} 14:00:00", 42.0, -70.0))  # its one usable receipt, far
        out.append(row("367000012", f"{day} 11:10:00", "4_0.5", LON))  # underscore digit separator
    return out


class TestDocumentedDifferences(Fixture):
    """Silver is stricter than the raw-file path in exactly the two documented ways."""
    rows_for = staticmethod(rows_with_differences)

    def test_only_the_documented_receipts_differ(self):
        raw = Counter(map(key, self.raw()))
        got = Counter(map(key, self.read()[0]))
        t = q1.epoch
        self.assertEqual(raw - got, Counter({
            ("367000010", t(f"{EVAL} 11:00:00"), 40.5, LON): 1,  # float(" 40.5") parses; GS-02 rejects
            ("367000012", t(f"{EVAL} 11:10:00"), 40.5, LON): 1,  # float("4_0.5") == 40.5
            ("367000011", t(f"{EVAL} 14:00:00"), 42.0, -70.0): 1,  # focal only via a quarantined row
        }))
        self.assertEqual(got - raw, Counter())

    def test_focal_count_differs_by_the_documented_vessels(self):
        raw_stats, silver_stats = {}, {}
        self.raw(raw_stats)
        self.read(stats=silver_stats)
        # 367000004 (next-day row, as in the base fixture), 367000011 (bad time) and the two
        # core rows whose coordinates only float() accepts (367000010, 367000012)
        self.assertEqual(raw_stats["focal_vessels"] - silver_stats["focal_vessels"], 4)


class TestContract(Fixture):
    def broken(self, change, day=EVAL, index=0):
        rows = copy.deepcopy(self.silver)
        change(rows[day][index])
        return rows

    def assertRefused(self, rows, msg=None):
        with self.assertRaises(ValueError, msg=msg):
            self.read(rows)

    def test_row_level_violations(self):
        cases = {
            "short mmsi": lambda r: r.update(mmsi="36700001"),
            "int mmsi": lambda r: r.update(mmsi=367000001),
            "space time": lambda r: r.update(event_time_utc=r["event_time_utc"].replace("T", " ")),
            "no Z": lambda r: r.update(event_time_utc=r["event_time_utc"][:-1]),
            "not a calendar time": lambda r: r.update(event_time_utc=f"{EVAL}T24:00:00Z"),
            "date differs": lambda r: r.update(date="2024-02-04"),
            "source_date differs": lambda r: r.update(source_date="2024-02-04"),
            "source_file differs": lambda r: r.update(source_file="ais-2024-02-04.csv.zst"),
            "bad digest": lambda r: r.update(source_sha256="X" * 64),
            "one coordinate": lambda r: r.update(latitude=None),
            "flag says invalid": lambda r: r.update(has_valid_position=False),
            "flag says valid": lambda r: r.update(longitude=None, latitude=None),
            "flag not bool": lambda r: r.update(has_valid_position=1),
            "int coordinate": lambda r: r.update(latitude=40),
            "nan coordinate": lambda r: r.update(latitude=float("nan")),
            "out of range": lambda r: r.update(longitude=-181.0),
            "missing field": lambda r: r.pop("has_valid_position"),
            "naive datetime": lambda r: r.update(event_time_utc=dt.datetime(2024, 2, 5, 10)),
            "fractional second": lambda r: r.update(
                event_time_utc=dt.datetime(2024, 2, 5, 10, 0, 0, 5, tzinfo=dt.timezone.utc)),
        }
        positioned = next(i for i, r in enumerate(self.silver[EVAL]) if r["has_valid_position"])
        for name, change in cases.items():
            self.assertRefused(self.broken(change, index=positioned), name)

    def test_row_in_the_wrong_partition(self):
        rows = copy.deepcopy(self.silver)
        stray = {**rows[EVAL][0], "source_sha256": self.hashes[BASELINE[0]]}  # only its day is wrong
        rows[BASELINE[0]].append(stray)
        self.assertRefused(rows)

    def test_mixed_digests_in_one_day(self):
        rows = self.broken(lambda r: r.update(source_sha256="0" * 64))
        self.assertRefused(rows)

    def test_day_set_must_match(self):
        rows = dict(self.silver)
        del rows[BASELINE[2]]
        self.assertRefused(rows)
        self.assertRefused({**self.silver, "2024-01-01": self.silver[BASELINE[0]]})
        self.assertRefused({**self.silver, BASELINE[1]: []})  # an empty day is not validated
        with self.assertRaises(ValueError):
            qs.receipts_from_heard_at(self.silver, REGION, [EVAL], [EVAL, *BASELINE], max_rows=MAX_ROWS)
        with self.assertRaises(ValueError):
            qs.receipts_from_heard_at({"2024-2-05": []}, REGION, ["2024-2-05"], [], max_rows=MAX_ROWS)

    def test_reviewer_forged_provenance_row(self):
        """PR #59 review: forged snapshot/row key/schema version on one row was accepted."""
        cases = {
            "row key": {"source_row_key": "not-a-key"},
            "schema version": {"schema_version": "forged"},
            "upper-case snapshot": {"source_snapshot": "B" * 64},
            "short snapshot": {"source_snapshot": "b" * 63},
            "upper-case row key": {"source_row_key": "A" * 64},
            "qc_flags not a list": {"qc_flags": "lat:malformed"},
            "qc_flags holds a non-string": {"qc_flags": [1]},
            "conflict not bool": {"same_time_conflict": 0},
            "multiplicity zero": {"duplicate_multiplicity": 0},
            "multiplicity bool": {"duplicate_multiplicity": True},
            "extra field": {"vessel_name": "X"},
        }
        for name, change in cases.items():
            self.assertRefused(self.broken(lambda r: r.update(change)), name)

    def test_one_snapshot_per_read(self):
        """PR #59 review: a second row from snapshot c on the same day was accepted."""
        rows = copy.deepcopy(self.silver)
        rows[EVAL].append({**rows[EVAL][0], "source_snapshot": OTHER_SNAPSHOT})
        self.assertRefused(rows, "second snapshot, same day")
        rows = copy.deepcopy(self.silver)
        for r in rows[BASELINE[0]]:
            r["source_snapshot"] = OTHER_SNAPSHOT  # one whole day from another snapshot
        self.assertRefused(rows, "second snapshot, other day")
        stats = {}
        self.read(stats=stats)
        self.assertEqual(stats["source_snapshot"], self.snapshot)

    def test_row_bound(self):
        n = sum(len(r) for r in self.silver.values())
        with self.assertRaisesRegex(ValueError, "max_rows"):
            qs.receipts_from_heard_at(self.silver, REGION, [EVAL], BASELINE, max_rows=n - 1)
        qs.receipts_from_heard_at(self.silver, REGION, [EVAL], BASELINE, max_rows=n)
        for bad in (0, -1, 1.5, True, None):
            with self.assertRaises(ValueError):
                qs.receipts_from_heard_at(self.silver, REGION, [EVAL], BASELINE, max_rows=bad)

    def test_bad_row_on_an_unselected_vessel_still_fails(self):
        """Rows are checked before selection, not only the receipts that are kept."""
        far = next(i for i, r in enumerate(self.silver[BASELINE[0]]) if r["mmsi"] == "366000001")
        self.assertRefused(self.broken(lambda r: r.update(schema_version="forged"), day=BASELINE[0], index=far))

    def test_schema_matches_gs05_writer(self):
        try:
            from ghost_ships.lake.silver_day import _SCHEMA
        except ImportError as exc:  # needs the optional PyArrow profile
            self.skipTest(f"silver_day not importable: {exc}")
        self.assertEqual(qs.HEARD_AT_SCHEMA, _SCHEMA["heard_at"])
        self.assertEqual(set(self.silver[EVAL][0]), qs.FIELDS)  # GS-05's in-memory rows too


@unittest.skipUnless(HAVE_SPARK, "pyspark and java required")
class TestSpark(Fixture):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        os.environ["PYTHONPATH"] = os.pathsep.join(
            p for p in (str(ROOT / "src"), os.environ.get("PYTHONPATH", "")) if p)
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[2]").appName("gs06-q1-silver")
                     .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "4").config("spark.ui.showConsoleProgress", "false")
                     .getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def frame(self, rows_by_day, schema=None):
        from pyspark.sql.types import _parse_datatype_string
        utc = dt.timezone.utc

        def value(name, v):
            if name == "event_time_utc" and isinstance(v, str):
                return dt.datetime.strptime(v, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=utc)
            return v
        names = [n for n, _ in qs.HEARD_AT_SCHEMA]
        ddl = schema or ", ".join(f"{n} {t}" for n, t in qs.HEARD_AT_SCHEMA)
        data = [tuple(value(n, r[n]) for n in names) for rs in rows_by_day.values() for r in rs]
        return self.spark.createDataFrame(data, _parse_datatype_string(ddl))

    def spark_read(self, rows_by_day, evals=(EVAL,), baseline=tuple(BASELINE)):
        df, sources = qs.receipts_df_from_heard_at(self.frame(rows_by_day), REGION, list(evals), list(baseline))
        return df.collect(), sources

    def test_same_receipts_and_events_as_python(self):
        from ghost_ships.detectors import coverage_gaps_spark as cgs
        heard = self.frame(self.silver)
        # an unrequested day in the table is ignored, as a partition filter would
        extra = self.frame({"2024-03-01": [{**r, "date": "2024-03-01", "source_date": "2024-03-01",
                                            "source_file": "ais-2024-03-01.csv.zst",
                                            "event_time_utc": r["event_time_utc"].replace(EVAL, "2024-03-01")}
                                           for r in self.silver[EVAL][:5]]})
        df, sources = qs.receipts_df_from_heard_at(heard.unionByName(extra), REGION, [EVAL], BASELINE)
        got = Counter((r["mmsi"], r["t"], r["lat"], r["lon"]) for r in df.collect())
        want, want_sources = self.read()
        self.assertEqual(got, Counter(map(key, want)))
        self.assertEqual(sources, want_sources)
        start = q1.epoch(f"{BASELINE[0]} 00:00:00")
        end = q1.epoch(f"{EVAL} 00:00:00") + 86400
        self.assertEqual(df.schema.simpleString(), "struct<mmsi:string,t:bigint,lat:double,lon:double>")
        events = cgs.collect_events(cgs.detect_spark(
            self.spark, df, CFG, window_start=start, window_end=end, available_days=set(DAYS),
            source_snapshot=self.snapshot))
        self.assertEqual(events, self.detect(want))

    def test_violations_fail_closed(self):
        positioned = next(i for i, r in enumerate(self.silver[EVAL]) if r["has_valid_position"])
        far = next(i for i, r in enumerate(self.silver[EVAL]) if r["mmsi"] == "366000001")
        cases = {
            "one coordinate": lambda r: r.update(latitude=None),
            "flag": lambda r: r.update(has_valid_position=False),
            "flag null": lambda r: r.update(has_valid_position=None),
            "date": lambda r: r.update(date=BASELINE[0], source_date=BASELINE[0]),
            "mmsi": lambda r: r.update(mmsi="36700001"),
            "source_file": lambda r: r.update(source_file="forged-file.csv.zst"),
            "upper-case digest": lambda r: r.update(source_sha256="X" * 64),
            "longitude 181": lambda r: r.update(longitude=181.0),
            "latitude NaN": lambda r: r.update(latitude=float("nan")),
            "null source_date": lambda r: r.update(source_date=None),
            "null date": lambda r: r.update(date=None),
            "null mmsi": lambda r: r.update(mmsi=None),
            "row key": lambda r: r.update(source_row_key="not-a-key"),
            "snapshot": lambda r: r.update(source_snapshot="B" * 64),
            "schema version": lambda r: r.update(schema_version="forged"),
            "null qc_flags": lambda r: r.update(qc_flags=None),
            "null in qc_flags": lambda r: r.update(qc_flags=[None]),
            "null conflict": lambda r: r.update(same_time_conflict=None),
            "multiplicity 0": lambda r: r.update(duplicate_multiplicity=0),
            "null multiplicity": lambda r: r.update(duplicate_multiplicity=None),
        }
        for name, change in cases.items():
            for index in (positioned, far):  # a kept receipt and a row that selection drops
                rows = copy.deepcopy(self.silver)
                change(rows[EVAL][index])
                with self.assertRaises(ValueError, msg=f"{name} @ {index}"):
                    self.spark_read(rows)

    def test_reviewer_one_row_frame(self):
        """PR #59 review: a forged one-row frame returned 0 receipts instead of failing."""
        r = {**self.silver[EVAL][0], "source_file": "forged-file.csv.zst", "source_sha256": "X" * 64,
             "longitude": 181.0, "latitude": 40.0, "has_valid_position": True}
        with self.assertRaises(ValueError):
            self.spark_read({EVAL: [r]}, evals=(EVAL,), baseline=())
        self.assertEqual(len(self.spark_read({EVAL: [self.silver[EVAL][0]]}, evals=(EVAL,), baseline=())[1]), 1)

    def test_snapshots_days_and_digests(self):
        rows = copy.deepcopy(self.silver)
        rows[EVAL].append({**rows[EVAL][0], "source_snapshot": OTHER_SNAPSHOT})
        with self.assertRaises(ValueError, msg="second snapshot, same day"):
            self.spark_read(rows)
        rows = copy.deepcopy(self.silver)
        for r in rows[BASELINE[0]]:
            r["source_snapshot"] = OTHER_SNAPSHOT
        with self.assertRaises(ValueError, msg="second snapshot, other day"):
            self.spark_read(rows)
        rows = dict(self.silver)
        del rows[BASELINE[0]]
        with self.assertRaises(ValueError, msg="missing day"):
            self.spark_read(rows)
        rows = copy.deepcopy(self.silver)
        rows[EVAL][0]["source_sha256"] = "0" * 64
        with self.assertRaises(ValueError, msg="mixed digests"):
            self.spark_read(rows)

    def test_schema_must_be_frozen(self):
        from pyspark.sql import functions as F
        ddl = ", ".join(f"{n} {t}" for n, t in qs.HEARD_AT_SCHEMA)
        frames = {
            "int multiplicity": self.frame(self.silver, ddl.replace("duplicate_multiplicity bigint",
                                                                    "duplicate_multiplicity int")),
            "text time": self.spark.createDataFrame(  # canonical text, not a timestamp column
                [tuple(r[n] for n, _ in qs.HEARD_AT_SCHEMA) for rs in self.silver.values() for r in rs],
                ddl.replace("event_time_utc timestamp", "event_time_utc string")),
            "extra column": self.frame(self.silver).withColumn("sog_knots", F.lit(0.0)),
            "missing column": self.frame(self.silver).drop("source_row_key"),
            "reordered": self.frame(self.silver).select(*reversed(self.frame(self.silver).columns)),
        }
        for name, frame in frames.items():
            with self.assertRaises(ValueError, msg=name):
                qs.receipts_df_from_heard_at(frame, REGION, [EVAL], BASELINE)

if __name__ == "__main__":
    unittest.main()
