"""Regression checks for review findings; no network, Spark or real data."""
from pathlib import Path
import sys
import unittest
import os
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.validation.gfw import agreement
from ghost_ships.common.io import write_events, lake_path


class TestUnavailableInterfaces(unittest.TestCase):
    def test_lake_layers_derive_from_the_selected_root(self):
        self.assertEqual(lake_path({"data_root": "data"}, "silver"), "data/silver")
        self.assertEqual(lake_path({"data_root": "hdfs:///ghost-ships/"}, "gold"),
                         "hdfs:///ghost-ships/gold")
        with self.assertRaises(ValueError):
            lake_path({"data_root": "data"}, "../elsewhere")

    def test_hdfs_upload_failure_is_propagated(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            (base / "bin").mkdir()
            stub = base / "bin/hdfs"
            stub.write_text('#!/bin/sh\n[ "$2" = "-put" ] && exit 42\nexit 0\n')
            stub.chmod(0o755)
            (base / "data/raw").mkdir(parents=True)
            (base / "data/raw/sample.csv").write_text("fixture\n")
            env = dict(os.environ, PATH=str(base / "bin") + os.pathsep + os.environ["PATH"],
                       HDFS_BASE="hdfs://nyu-dataproc-m/user/test/ghost-ships")
            result = subprocess.run(["bash", str(ROOT / "scripts/setup_hdfs.sh"), "--sample"],
                                    cwd=tmp, env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 42)

    def test_clean_preserves_gold_and_checkpoint_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            shutil.copyfile(ROOT / "Makefile", base / "Makefile")
            sentinels = [base / "data/gold/event", base / "data/checkpoints/state"]
            for f in sentinels:
                f.parent.mkdir(parents=True, exist_ok=True)
                f.write_text("retain")
            result = subprocess.run(["make", "clean"], cwd=tmp, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertTrue(all(f.exists() for f in sentinels))

    def test_dashboard_stub_cannot_report_success(self):
        result = subprocess.run([sys.executable, str(ROOT / "dashboard/app.py")],
                                capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("not implemented", result.stderr.lower())

    def test_compose_is_not_presented_as_a_default_runtime(self):
        self.assertFalse((ROOT / 'docker-compose.yml').exists(),
                         'unverified Compose must not be a root runtime entrypoint')
        text = (ROOT / 'docs/archive/docker-compose.unverified.yml').read_text()
        self.assertEqual(text.count('profiles: ["unverified"]'), 3)
        self.assertNotIn('"8888:8888"', text)
        self.assertIn("127.0.0.1:27017:27017", text)

    def test_hdfs_requires_fully_qualified_root(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            (base / "bin").mkdir()
            stub = base / "bin/hdfs"
            stub.write_text("#!/bin/sh\nexit 0\n")
            stub.chmod(0o755)
            (base / "data/raw").mkdir(parents=True)
            (base / "data/raw/sample.csv").write_text("fixture\n")
            env = dict(os.environ, PATH=str(base / "bin") + os.pathsep + os.environ["PATH"])
            # No HDFS_BASE and no config.yaml with hdfs:// -> must fail closed
            result = subprocess.run(["bash", str(ROOT / "scripts/setup_hdfs.sh"), "--sample"],
                                    cwd=tmp, env=env, capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("hdfs://", result.stderr)
            # Authority-less URI must also fail closed (e.g. hdfs:///ghost-ships)
            env2 = dict(env, HDFS_BASE="hdfs:///ghost-ships")
            result2 = subprocess.run(["bash", str(ROOT / "scripts/setup_hdfs.sh"), "--sample"],
                                     cwd=tmp, env=env2, capture_output=True, text=True)
            self.assertNotEqual(result2.returncode, 0)
            self.assertIn("hdfs://", result2.stderr)

    def test_sample_stub_cannot_report_success(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = subprocess.run(["bash", str(ROOT / "scripts/download_marinecadastre.sh"), "--sample"],
                                    cwd=tmp, capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("not implemented", result.stderr.lower())

    def test_unversioned_gold_publishing_is_disabled(self):
        class NoWrite:
            @property
            def write(self):
                self.touched = True
                return self
            def mode(self, *a): return self
            def partitionBy(self, *a): return self
            def parquet(self, *a): return None
        df = NoWrite()
        df.touched = False
        with self.assertRaisesRegex(NotImplementedError, "snapshot"):
            write_events(df, {"data_root": "unused"}, "gaps")
        self.assertFalse(df.touched)

    def test_gfw_cannot_match_unrelated_vessels_by_proximity(self):
        ours = [{"type": "gap", "mmsi": "111111111", "t_s": 1, "lat": 1, "lon": 1}]
        reference = [{"type": "gap", "mmsi": "222222222", "t_s": 1, "lat": 1, "lon": 1}]
        with self.assertRaisesRegex(NotImplementedError, "identity"):
            agreement(ours, reference)
