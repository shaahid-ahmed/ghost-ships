"""Coverage grid: Hadoop Streaming scripts vs a single-process oracle vs the GS-05 adapter rules.

Runs the real job scripts through coverage_grid_local (input splits, combiners, several
reducers, byte-sorted shuffle). Needs only Python and `sort`; no Hadoop or Spark.
"""
from pathlib import Path
import os
import random
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.detectors import coverage_grid as g  # noqa: E402
from ghost_ships.detectors import coverage_grid_local as mr  # noqa: E402
from ghost_ships.detectors.q1_pilot import load_thresholds  # noqa: E402
from ghost_ships.ingest.validation import HEADER  # noqa: E402
from ghost_ships.lake import bronze  # noqa: E402

CFG = load_thresholds(ROOT / "configs/config.yaml")
CELL, BIN = CFG["coverage_grid_cell_deg"], CFG["coverage_bin_minutes"]
DAY = "2024-02-05"


def row(mmsi="367000001", ts=f"{DAY} 10:07:30", lon="-73.95", lat="40.55", name="ALPHA"):
    fields = [mmsi, ts, lon, lat, "0.1", "10", "511", name, "", "", "70", "0", "100", "20", "5", "", "A"]
    return ",".join(f'"{f}"' if "," in f else f for f in fields)


FIXTURE = [
    ",".join(HEADER),
    row(),                                          # A: cell (405,-740), bin 10:00
    row(),                                          # exact duplicate: still one vessel
    row(ts=f"{DAY} 10:14:59"),                      # same vessel, same bin, later report
    row(mmsi="367000002", ts=f"{DAY} 10:01:00"),     # B: same cell and bin -> 2 vessels
    row(mmsi="367000003", name="SHIP, WITH COMMA"),  # C: quoted comma in vessel name, valid
    row(ts=f"{DAY} 10:15:00"),                      # A in the next bin
    row(lat="40.65"),                               # A in the cell to the north
    row(lon="-74.05", mmsi="367000004"),             # D: cell west (-741)
    row(mmsi="36700000X"),                           # invalid MMSI
    row(ts=f"{DAY} 25:00:00"),                       # invalid time
    row(ts="2024-02-06 00:00:10"),                   # outside the file's source day
    row(lat="91", lon="181", mmsi="367000005"),      # sentinel position: heard, no cell
    row(lat="", mmsi="367000006"),                   # missing latitude
    row(lat="95.0", mmsi="367000007"),               # out-of-range latitude
    row(lat="4O.5", mmsi="367000008"),               # malformed latitude
    "367000009,2024-02-05 10:00:00,-73.9,40.5",      # wrong field count
]
EXPECTED_OUTCOMES = {"keyed": 8, "header": 1, "csv_error": 0, "wrong_field_count": 1,
                     "unusable_receipt": 2, "outside_source_date": 1, "no_valid_position": 4}


def write(tmp, lines, day=DAY):
    path = Path(tmp) / f"ais-{day}.csv"
    path.write_text("\n".join(lines) + "\n")
    return path


def random_day(seed, n=3000, day=DAY):
    rng = random.Random(seed)
    lines = [",".join(HEADER)]
    for _ in range(n):
        mmsi = f"3670{rng.randrange(60):05d}"
        ts = f"{day} {rng.randrange(24):02d}:{rng.randrange(60):02d}:{rng.randrange(60):02d}"
        lat, lon = f"{40.3 + rng.random() * 0.5:.5f}", f"{-74.2 + rng.random() * 0.6:.5f}"
        roll = rng.random()
        if roll < 0.04:
            lat = "91"
        elif roll < 0.06:
            mmsi = "12345"
        elif roll < 0.07:
            ts = "2024-02-06 01:00:00"
        line = row(mmsi=mmsi, ts=ts, lat=lat, lon=lon)
        lines += [line] * (2 if roll > 0.9 else 1)
    return lines


class TestRowRules(unittest.TestCase):
    def test_outcomes_for_every_fixture_row(self):
        _, outcomes = g.oracle([(f"ais-{DAY}.csv", FIXTURE)], CELL, BIN)
        self.assertEqual(outcomes, EXPECTED_OUTCOMES)

    def test_same_rows_kept_as_gs05_adapter_positions(self):
        for i, line in enumerate(FIXTURE[1:], 1):
            fields = next(__import__("csv").reader([line]))
            ev = bronze.adapt_row(fields, source_date=DAY, source_sha256="0" * 64, ordinal=i)
            adapter_keeps = ev["disposition"] == "bronze" and ev["position"] is not None
            outcome, _ = g.line_key(line, DAY, *g.params(CELL, BIN))
            with self.subTest(row=i):
                self.assertEqual(outcome == "keyed", adapter_keeps)

    def test_cells_and_bins_use_floor_edges(self):
        cell, bin_s = g.params(CELL, BIN)
        _, key = g.line_key(row(lat="40.55", lon="-73.95"), DAY, cell, bin_s)
        self.assertEqual(key[:2], (405, -740))
        _, west = g.line_key(row(lon="-74.05"), DAY, cell, bin_s)
        self.assertEqual(west[1], -741)
        _, end = g.line_key(row(ts=f"{DAY} 10:14:59"), DAY, cell, bin_s)
        _, nxt = g.line_key(row(ts=f"{DAY} 10:15:00"), DAY, cell, bin_s)
        self.assertEqual(nxt[2] - end[2], 1)

    def test_bad_parameters_and_file_names_fail_closed(self):
        for bad in ((0, 15), (float("nan"), 15), (0.1, 7), (0.1, 0)):
            with self.subTest(params=bad), self.assertRaises(ValueError):
                g.params(*bad)
        with self.assertRaises(ValueError):
            g.source_date_of("hdfs://x/raw/notes.csv")
        self.assertEqual(g.source_date_of("hdfs://nn/user/a/raw/ais-2024-02-05.csv.zst"), DAY)


class TestStreamingJobs(unittest.TestCase):
    def test_fixture_grid_matches_hand_count_and_oracle(self):
        with tempfile.TemporaryDirectory() as tmp:
            got, counters = mr.run([write(tmp, FIXTURE)], CELL, BIN)
        want, _ = g.oracle([(f"ais-{DAY}.csv", FIXTURE)], CELL, BIN)
        self.assertEqual(got, want)
        b10 = g.epoch(f"{DAY} 10:00:00") // (BIN * 60)
        self.assertEqual(got[(405, -740, b10)], 3)   # A (3 reports, 1 duplicate), B, C
        self.assertEqual(got[(405, -740, b10 + 1)], 1)
        self.assertEqual(got[(406, -740, b10)], 1)
        self.assertEqual(got[(405, -741, b10)], 1)
        self.assertEqual(len(got), 4)
        self.assertEqual({k: counters.get(k, 0) for k in EXPECTED_OUTCOMES if EXPECTED_OUTCOMES[k]},
                         {k: v for k, v in EXPECTED_OUTCOMES.items() if v})

    def test_result_independent_of_splits_reducers_and_combiner(self):
        lines = random_day(7)
        want, _ = g.oracle([(f"ais-{DAY}.csv", lines)], CELL, BIN)
        with tempfile.TemporaryDirectory() as tmp:
            path = write(tmp, lines)
            for splits, reducers, combine in ((1, 1, False), (4, 3, True), (7, 5, False)):
                with self.subTest(splits=splits, reducers=reducers, combine=combine):
                    got, _ = mr.run([path], CELL, BIN, splits=splits, reducers=reducers, combine=combine)
                    self.assertEqual(got, want)

    def test_two_source_days_keep_their_own_day_rule(self):
        a, b = random_day(1, 800), random_day(2, 800, day="2024-02-06")
        want, _ = g.oracle([(f"ais-{DAY}.csv", a), ("ais-2024-02-06.csv", b)], CELL, BIN)
        with tempfile.TemporaryDirectory() as tmp:
            got, _ = mr.run([write(tmp, a), write(tmp, b, day="2024-02-06")], CELL, BIN)
        self.assertEqual(got, want)

    def test_mapper_runs_in_a_hadoop_task_layout_from_the_project_zip(self):
        """-files entries live in separate cache folders, linked into the task dir; no src/ there."""
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            subprocess.run([sys.executable, str(ROOT / "scripts/build_package.py"), "--output",
                            str(tmp / "cache1" / "ghost_ships.zip")], check=True, capture_output=True)
            (tmp / "cache2").mkdir()
            (tmp / "cache2" / "dedup_mapper.py").write_bytes((mr.JOBS / "dedup_mapper.py").read_bytes())
            task = tmp / "task"
            task.mkdir()
            for name, cache in (("ghost_ships.zip", "cache1"), ("dedup_mapper.py", "cache2")):
                (task / name).symlink_to(tmp / cache / name)
            env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
            env["mapreduce_map_input_file"] = f"hdfs://nn/raw/ais-{DAY}.csv"
            proc = subprocess.run([sys.executable, "dedup_mapper.py", "--cell-deg", str(CELL), "--bin-minutes",
                                   str(BIN)], input="\n".join(FIXTURE).encode(), capture_output=True, cwd=task, env=env)
        self.assertEqual(proc.returncode, 0, proc.stderr.decode())
        self.assertEqual(len(proc.stdout.decode().splitlines()), EXPECTED_OUTCOMES["keyed"])
        self.assertIn(b"reporter:counter:coverage_grid,keyed,8", proc.stderr)

    def test_hadoop_default_reduce_key_fields_reproduces_the_yarn_failure(self):
        """Streaming re-splits combiner output with stream.num.reduce.output.key.fields (default 1).

        On YARN (2026-12-04, application_1788279331828_13940) that grouped job 1 by cell_lat alone:
        823 reduce groups, duplicates kept, too many cell-bins. The runner must reproduce it.
        """
        lines = random_day(5, n=4000)
        want, _ = g.oracle([(f"ais-{DAY}.csv", lines)], CELL, BIN)
        with tempfile.TemporaryDirectory() as tmp:
            path = write(tmp, lines)
            broken, _ = mr.run([path], CELL, BIN, splits=4, reducers=2, key_fields=((4, 1), (3, 1)))
            fixed, _ = mr.run([path], CELL, BIN, splits=4, reducers=2)
        self.assertNotEqual(broken, want)
        self.assertGreater(sum(broken.values()), sum(want.values()))
        self.assertEqual(fixed, want)

    def test_cluster_script_keeps_the_whole_key_after_the_combiner(self):
        script = (ROOT / "scripts/run_coverage_grid_hadoop.sh").read_text()
        for map_fields, reduce_fields in (mr.JOB1_KEY_FIELDS, mr.JOB2_KEY_FIELDS):
            with self.subTest(job_key_fields=map_fields):
                self.assertIn(f"-D stream.num.map.output.key.fields={map_fields} "
                              f"-D stream.num.reduce.output.key.fields={reduce_fields}", script)
        self.assertIn('-combiner "python3 dedup_reducer.py --combiner"', script)

    def test_reducer_counter_is_the_true_distinct_count(self):
        lines = random_day(9, n=2000)
        want, _ = g.oracle([(f"ais-{DAY}.csv", lines)], CELL, BIN)
        with tempfile.TemporaryDirectory() as tmp:
            _, counters = mr.run([write(tmp, lines)], CELL, BIN, splits=3, reducers=2)
        self.assertEqual(counters["reduce_distinct_cell_bin_vessels"], sum(want.values()))
        self.assertNotIn("reduce_combiner_output_records", counters)

    def test_mapper_refuses_to_guess_the_source_day(self):
        env = {k: v for k, v in os.environ.items() if k not in ("mapreduce_map_input_file", "map_input_file")}
        proc = subprocess.run([sys.executable, str(mr.JOBS / "dedup_mapper.py"), "--cell-deg", str(CELL),
                               "--bin-minutes", str(BIN)], input=FIXTURE[1].encode(), capture_output=True, env=env)
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn(b"source day", proc.stderr)


if __name__ == "__main__":
    unittest.main()
