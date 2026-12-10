"""GS-05 source-bound, full-day *staging* tests (not published Parquet)."""
import csv
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ghost_ships.ingest.download import BASE_URL, file_name, sha256_of
from ghost_ships.ingest.validation import HEADER, validate_file

DAY = "2024-01-02"
BUDGET = 1 << 20  # synthetic CSV only; real-day budget is explicitly supplied


class SourceBoundStageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.raw_dir = self.root / "raw"
        self.raw_dir.mkdir()
        self.stage_root = self.root / "bronze"
        rows = []
        for ordinal, (lon, lat) in enumerate(((-74.0, 40.0), (181.0, 40.0),
                                               (-74.0, 40.0), (-70.0, 40.0)), 1):
            row = {k: "" for k in HEADER}
            row.update(mmsi="368219290", base_date_time=f"{DAY} 00:00:00",
                       longitude=str(lon), latitude=str(lat), sog="0", transceiver="A")
            rows.append([row[k] for k in HEADER])
        buf = io.StringIO(newline="")
        writer = csv.writer(buf)
        writer.writerow(HEADER)
        writer.writerows(rows)
        self.path = self.raw_dir / file_name(DAY)
        self.path.write_bytes(subprocess.run(["zstd", "-q", "-c"], input=buf.getvalue().encode(),
                                             check=True, capture_output=True).stdout)
        report = validate_file(self.path, DAY)
        record = {"date": DAY, "url": BASE_URL + self.path.name, "path": str(self.path),
                  "status": "complete", "server_bytes": self.path.stat().st_size,
                  "local_bytes": self.path.stat().st_size, "sha256": sha256_of(self.path),
                  "etag": "0xAB12CD34", "validation": report}
        (self.raw_dir / "_manifest.jsonl").write_text(json.dumps(record) + "\n")

    def test_full_decoded_day_is_staged_with_consumer_byte_hash_and_physical_rows(self):
        from ghost_ships.lake.stage import stage_day
        result = stage_day(self.raw_dir, DAY, self.stage_root, max_stage_bytes=BUDGET)
        self.assertEqual(result["source_sha256"], sha256_of(self.path))
        self.assertEqual(result["row_count"], 4)
        self.assertEqual(result["status"], "validated_stage_not_lake")
        dest = self.stage_root / result["source_snapshot"] / f"date={DAY}"
        self.assertEqual(Path(result["path"]), dest.resolve())
        self.assertEqual(json.loads((dest / "manifest.json").read_text()),
                         {k: v for k, v in result.items() if k != "path"})
        with (dest / "rows.jsonl").open() as stream:
            staged = [json.loads(line) for line in stream]
        self.assertEqual(len(staged), 4)
        self.assertEqual(len({r["source_row_key"] for r in staged}), 4)
        self.assertEqual([r["source_ordinal"] for r in staged], [1, 2, 3, 4])
        self.assertEqual(staged[1]["heard_at"], f"{DAY}T00:00:00Z")
        self.assertIsNone(staged[1]["position"])
        self.assertEqual([r["disposition"] for r in staged], ["bronze"] * 4)
        self.assertEqual(result["counts"], {"bronze": 4, "quarantine": 0})
        self.assertEqual(result["verified_source_days"], {DAY: sha256_of(self.path)})

    def test_same_source_rerun_reuses_verified_stage_without_replacing_bytes(self):
        from ghost_ships.lake.stage import stage_day
        first = stage_day(self.raw_dir, DAY, self.stage_root, max_stage_bytes=BUDGET)
        rows = Path(first["path"]) / "rows.jsonl"
        before = rows.stat().st_mtime_ns
        self.assertEqual(stage_day(self.raw_dir, DAY, self.stage_root, max_stage_bytes=BUDGET), first)
        self.assertEqual(rows.stat().st_mtime_ns, before)

    def test_changed_consumed_bytes_cannot_be_published_under_old_manifest(self):
        from ghost_ships.lake import stage
        from ghost_ships.lake.source import verify_input_set
        old = verify_input_set(self.raw_dir, [DAY])
        original = stage.verify_input_set
        def mutate_after_preflight(*args):
            self.path.write_bytes(self.path.read_bytes() + b"changed")
            return old
        with patch.object(stage, "verify_input_set", side_effect=mutate_after_preflight):
            with self.assertRaisesRegex(ValueError, "consumed.*hash|decoder"):
                stage.stage_day(self.raw_dir, DAY, self.stage_root, max_stage_bytes=BUDGET)
        self.assertFalse(list(self.stage_root.glob("*/date=*")), "no partial day published")
        self.assertTrue(list(self.stage_root.glob(".staging-*")), "failed staging preserved for audit")

    def test_existing_stage_with_edited_evidence_fails_closed(self):
        from ghost_ships.lake.stage import stage_day
        first = stage_day(self.raw_dir, DAY, self.stage_root, max_stage_bytes=BUDGET)
        (Path(first["path"]) / "rows.jsonl").write_text("tampered\n")
        with self.assertRaisesRegex(ValueError, "existing.*stage|digest"):
            stage_day(self.raw_dir, DAY, self.stage_root, max_stage_bytes=BUDGET)

    def test_interrupted_stage_before_ready_requires_manual_recovery(self):
        from ghost_ships.lake import stage
        original = stage.os.link
        def fail_readiness(src, dest, **kwargs):
            if Path(dest).name == ".ready":
                raise OSError("injected interruption before readiness")
            return original(src, dest, **kwargs)
        with patch.object(stage.os, "link", side_effect=fail_readiness):
            with self.assertRaisesRegex(OSError, "injected interruption"):
                stage.stage_day(self.raw_dir, DAY, self.stage_root, max_stage_bytes=BUDGET)
        incomplete = list(self.stage_root.glob("*/date=*"))
        self.assertEqual(len(incomplete), 1)
        self.assertTrue((incomplete[0] / "manifest.json").is_file())
        self.assertFalse((incomplete[0] / ".ready").exists())
        with self.assertRaisesRegex(ValueError, "unready|manual"):
            stage.stage_day(self.raw_dir, DAY, self.stage_root, max_stage_bytes=BUDGET)
        self.assertFalse((incomplete[0] / ".ready").exists())

    def test_removed_readiness_marker_is_not_regenerated_implicitly(self):
        from ghost_ships.lake.stage import stage_day
        first = stage_day(self.raw_dir, DAY, self.stage_root, max_stage_bytes=BUDGET)
        ready = Path(first["path"]) / ".ready"
        ready.unlink()
        with self.assertRaisesRegex(ValueError, "unready|manual"):
            stage_day(self.raw_dir, DAY, self.stage_root, max_stage_bytes=BUDGET)
        self.assertFalse(ready.exists())

    def test_existing_manifest_counts_must_reconcile_with_row_count(self):
        from ghost_ships.lake.stage import stage_day
        first = stage_day(self.raw_dir, DAY, self.stage_root, max_stage_bytes=BUDGET)
        manifest = Path(first["path"]) / "manifest.json"
        forged = json.loads(manifest.read_text())
        forged["counts"] = {"bronze": 0, "quarantine": 0}
        manifest.write_text(json.dumps(forged))
        with self.assertRaisesRegex(ValueError, "existing.*counts|row count"):
            stage_day(self.raw_dir, DAY, self.stage_root, max_stage_bytes=BUDGET)

    def test_rerun_must_compare_existing_row_count_to_verified_source_day(self):
        import hashlib
        from ghost_ships.lake.stage import stage_day
        first = stage_day(self.raw_dir, DAY, self.stage_root, max_stage_bytes=BUDGET)
        dest = Path(first["path"])
        rows = dest / "rows.jsonl"
        shorter = b"".join(rows.read_bytes().splitlines(keepends=True)[:3])
        rows.write_bytes(shorter)
        manifest = dest / "manifest.json"
        forged = json.loads(manifest.read_text())
        forged.update(row_count=3, counts={"bronze": 3, "quarantine": 0},
                      rows_sha256=hashlib.sha256(shorter).hexdigest())
        manifest.write_text(json.dumps(forged))
        (dest / ".ready").write_text(hashlib.sha256(manifest.read_bytes()).hexdigest() + "\n")
        with self.assertRaisesRegex(ValueError, "source.*count|existing.*source"):
            stage_day(self.raw_dir, DAY, self.stage_root, max_stage_bytes=BUDGET)

    def test_concurrent_empty_destination_is_not_replaced(self):
        from ghost_ships.lake import stage
        from ghost_ships.lake.source import verify_input_set
        dest = self.stage_root.resolve() / verify_input_set(self.raw_dir, [DAY])["source_snapshot"] / f"date={DAY}"
        original = stage.os.mkdir
        injected = False
        def race(path, mode=0o777, **kwargs):
            nonlocal injected
            if Path(path) == dest and not injected:
                injected = True
                original(path, mode, **kwargs)  # another writer wins an empty destination
            return original(path, mode, **kwargs)
        with patch.object(stage.os, "mkdir", side_effect=race):
            with self.assertRaises((FileExistsError, ValueError)):
                stage.stage_day(self.raw_dir, DAY, self.stage_root, max_stage_bytes=BUDGET)
        paths = list(self.stage_root.glob("*/date=*"))
        self.assertEqual(len(paths), 1)
        self.assertEqual(list(paths[0].iterdir()), [])

    def test_symlink_swap_during_preflight_cannot_write_into_raw(self):
        from ghost_ships.lake import stage
        from ghost_ships.lake.source import verify_input_set
        safe = self.root / "safe"
        safe.mkdir()
        alias = self.root / "alias"
        alias.symlink_to(safe, target_is_directory=True)
        original = verify_input_set
        def swap(*args):
            result = original(*args)
            alias.unlink()
            alias.symlink_to(self.raw_dir, target_is_directory=True)
            return result
        before = {p.name for p in self.raw_dir.iterdir()}
        with patch.object(stage, "verify_input_set", side_effect=swap):
            try:
                stage.stage_day(self.raw_dir, DAY, alias)
            except ValueError:
                pass  # rejecting a changed root is also safe
        self.assertEqual({p.name for p in self.raw_dir.iterdir()}, before,
                         "no staging directory or promoted snapshot may enter raw")

    def test_late_latest_manifest_failure_never_returns_a_ready_stage(self):
        from ghost_ships.lake import stage
        from ghost_ships.lake.source import verify_input_set
        original = verify_input_set
        calls = 0
        def append_after_second_check(*args):
            nonlocal calls
            result = original(*args)
            calls += 1
            if calls == 2:
                previous = json.loads((self.raw_dir / "_manifest.jsonl").read_text().splitlines()[-1])
                with (self.raw_dir / "_manifest.jsonl").open("a") as stream:
                    stream.write(json.dumps({**previous, "status": "failed"}) + "\n")
            return result
        with patch.object(stage, "verify_input_set", side_effect=append_after_second_check):
            with self.assertRaises(ValueError):
                stage.stage_day(self.raw_dir, DAY, self.stage_root, max_stage_bytes=BUDGET)
        self.assertFalse(list(self.stage_root.glob("*/date=*/.ready")))

    def test_explicit_output_budget_stops_large_day_before_promotion(self):
        from ghost_ships.lake.stage import stage_day
        with self.assertRaisesRegex(ValueError, "budget"):
            stage_day(self.raw_dir, DAY, self.stage_root, max_stage_bytes=100)
        self.assertFalse(list(self.stage_root.glob("*/date=*")))

    def test_early_stop_terminates_decoder_without_blocking_feeder(self):
        """An early disk-budget failure must not hang on a full compressed pipe."""
        import random
        rng = random.Random(5)
        payload = io.StringIO(newline="")
        writer = csv.writer(payload)
        writer.writerow(HEADER)
        for i in range(7000):
            row = ["" for _ in HEADER]
            row[0], row[1] = "368219290", f"{DAY} 00:00:00"
            row[2], row[3] = "-74", "40"
            row[7] = "".join(chr(65 + rng.randrange(26)) for _ in range(700))
            writer.writerow(row)
        source = self.root / "large.csv.zst"
        source.write_bytes(subprocess.run(["zstd", "-q", "-c"], input=payload.getvalue().encode(),
                                          check=True, capture_output=True).stdout)
        code = ('from pathlib import Path; from ghost_ships.lake.stage import _consumed_rows; '
                'g=_consumed_rows(Path(__import__("sys").argv[1]), "2024-01-02", '
                '__import__("sys").argv[2]); next(g); g.close()')
        import os
        env = dict(os.environ, PYTHONPATH=str(ROOT / "src"))
        result = subprocess.run([sys.executable, "-c", code, str(source), sha256_of(source)],
                                env=env, capture_output=True, timeout=8)
        self.assertEqual(result.returncode, 0, result.stderr.decode()[-500:])


if __name__ == "__main__":
    unittest.main()
