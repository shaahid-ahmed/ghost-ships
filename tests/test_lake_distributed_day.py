"""Fail-closed HDFS handoff plan; no cluster writes or publication."""
import csv
import hashlib
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from ghost_ships.ingest.download import BASE_URL, file_name, sha256_of
from ghost_ships.ingest.validation import HEADER, validate_file

DAY = "2024-01-02"


class DistributedUriTests(unittest.TestCase):
    def test_rejects_non_numeric_hdfs_port(self):
        from ghost_ships.lake.distributed_day import _hdfs_root
        with self.assertRaisesRegex(ValueError, "HDFS"):
            _hdfs_root("hdfs://namenode:not-a-port/private")

    def test_rejects_traversal_local_paths_and_credentials(self):
        from ghost_ships.lake.distributed_day import _hdfs_root
        for uri in ("file:///tmp/bronze", "hdfs://host/p/../q", "hdfs://host/p/%2e%2e/q",
                    "hdfs://user@host/private", "hdfs://host/p?key=secret", "hdfs://host:0/p"):
            with self.subTest(uri=uri), self.assertRaises(ValueError):
                _hdfs_root(uri)


class DistributedDayPlanTests(unittest.TestCase):
    def setUp(self):
        try:
            import pyarrow  # noqa: F401
        except ImportError:
            self.skipTest("hash-locked optional PyArrow profile not installed")
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.raw, self.source, self.typed = (root / name for name in ("raw", "stage", "typed"))
        self.raw.mkdir()
        record = dict.fromkeys(HEADER, "")
        record.update(mmsi="368219290", base_date_time=DAY + " 00:00:00",
                      longitude="-74", latitude="40", sog="0", transceiver="A")
        csv_text = io.StringIO(newline="")
        writer = csv.writer(csv_text)
        writer.writerow(HEADER)
        writer.writerow([record[k] for k in HEADER])
        writer.writerow([record[k] if k != "base_date_time" else "2024-01-03 00:00:00"
                         for k in HEADER])
        archive = self.raw / file_name(DAY)
        archive.write_bytes(subprocess.run(["zstd", "-q", "-c"],
                                           input=csv_text.getvalue().encode(),
                                           capture_output=True, check=True).stdout)
        report = validate_file(archive, DAY)
        manifest_row = {"date": DAY, "url": BASE_URL + archive.name, "path": str(archive),
                        "status": "complete", "server_bytes": archive.stat().st_size,
                        "local_bytes": archive.stat().st_size, "sha256": sha256_of(archive),
                        "etag": "0xAB12CD34", "validation": report}
        (self.raw / "_manifest.jsonl").write_text(json.dumps(manifest_row) + "\n")
        from ghost_ships.lake.stage import stage_day
        from ghost_ships.lake.parquet_day import write_typed_day
        stage_day(self.raw, DAY, self.source, max_stage_bytes=1 << 20)
        write_typed_day(self.raw, DAY, self.source, self.typed,
                        batch_rows=2, max_output_bytes=1 << 20)

    def plan(self, **kwargs):
        from ghost_ships.lake.distributed_day import plan_distributed_day
        limits = {"batch_rows": 2, "max_source_rows": 10}
        limits.update(kwargs)
        return plan_distributed_day(self.raw, DAY, self.source, self.typed,
                                    "hdfs://namenode:8020/private/gs05", **limits)

    def test_plan_preserves_verified_source_and_typed_evidence_without_claiming_readiness(self):
        plan = self.plan()
        self.assertEqual(plan["status"], "planned_only_unverified_hdfs")
        self.assertIs(plan["ready"], False)
        self.assertIs(plan["remote_verified"], False)
        self.assertIs(plan["publication_allowed"], False)
        self.assertEqual(plan["target_write_mode"], "error_if_exists")
        self.assertEqual(plan["row_count"], 2)
        self.assertEqual(plan["counts"], {"bronze": 1, "quarantine": 1})
        from ghost_ships.detectors.q1_pilot import source_snapshot_id
        self.assertEqual(plan["source_snapshot"], source_snapshot_id(
            {DAY: sha256_of(self.raw / file_name(DAY))}))
        self.assertEqual(plan["source_manifest_sha256"], sha256_of(self.raw / "_manifest.jsonl"))
        self.assertEqual(plan["source_stage_rows_sha256"], sha256_of(next(self.source.rglob("rows.jsonl"))))
        self.assertEqual(plan["source_stage_manifest_sha256"],
                         sha256_of(next(self.source.rglob("manifest.json"))))
        self.assertEqual(plan["typed_manifest_sha256"],
                         sha256_of(next(self.typed.rglob("manifest.json"))))
        import pyarrow.parquet as pq
        schema = pq.read_schema(next(self.typed.rglob("bronze.parquet")))
        self.assertEqual(plan["typed_schema"], [
            {"name": field.name, "type": str(field.type), "nullable": field.nullable}
            for field in schema])
        self.assertEqual(plan["typed_files"], {branch + ".parquet": sha256_of(next(self.typed.rglob(branch + ".parquet")))
                                               for branch in ("bronze", "quarantine")})
        self.assertEqual(plan["targets"], {
            branch: f"hdfs://namenode:8020/private/gs05/{plan['source_snapshot']}/date={DAY}/{branch}"
            for branch in ("bronze", "quarantine")})
        self.assertNotIn(".ready", str(plan))
        self.assertFalse((self.typed / "distributed_manifest.json").exists())

    def test_manifest_change_during_local_parity_cannot_be_planned(self):
        from ghost_ships.lake import distributed_day
        real = distributed_day.verify_typed_day
        manifest = self.raw / "_manifest.jsonl"

        def alter_after_parity(*args, **kwargs):
            result = real(*args, **kwargs)
            manifest.write_bytes(manifest.read_bytes() + b"\n")
            return result

        with patch.object(distributed_day, "verify_typed_day", side_effect=alter_after_parity):
            with self.assertRaisesRegex(ValueError, "manifest.*changed"):
                self.plan()

    def test_row_ceiling_refuses_full_day_before_typed_parity(self):
        from ghost_ships.lake import distributed_day
        with patch.object(distributed_day, "verify_typed_day") as parity:
            with self.assertRaisesRegex(ValueError, "ceiling"):
                self.plan(max_source_rows=1)
            parity.assert_not_called()

    def test_missing_ready_marker_refuses_plan(self):
        (next(self.typed.rglob("manifest.json")).parent / ".ready").unlink()
        with self.assertRaisesRegex(ValueError, "unready|incomplete"):
            self.plan()

    def test_typed_value_tamper_refuses_plan_even_when_resealed(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        branch = next(self.typed.rglob("bronze.parquet"))
        rows = pq.read_table(branch).to_pylist()
        rows[0]["raw_longitude"] = "-75"
        pq.write_table(pa.Table.from_pylist(rows, schema=pq.read_schema(branch)), branch)
        manifest = branch.parent / "manifest.json"
        recorded = json.loads(manifest.read_text())
        recorded["files"]["bronze.parquet"] = sha256_of(branch)
        manifest.write_text(json.dumps(recorded) + "\n")
        (branch.parent / ".ready").write_text(sha256_of(manifest) + "\n")
        with self.assertRaisesRegex(ValueError, "typed row value differs"):
            self.plan()


if __name__ == "__main__":
    unittest.main()
