"""Selected-runtime contracts; these checks need no Spark installation."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import zipfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))


class TestRuntimePaths(unittest.TestCase):
    def test_checkpoint_cannot_escape_root_or_use_an_independent_uri(self):
        from ghost_ships.common.runtime import resolve_runtime_paths
        for suffix in ('../outside', '/local/checkpoints', 'hdfs:///elsewhere',
                       'checkpoints/../../outside', 'checkpoints\\\\outside', '', None):
            with self.subTest(suffix=suffix), self.assertRaises(ValueError):
                resolve_runtime_paths({'data_root': 'hdfs:///user/test/project',
                                       'streaming': {'checkpoint_suffix': suffix}})

    def test_all_layers_and_checkpoint_resolve_under_selected_root(self):
        import importlib.util
        self.assertIsNotNone(importlib.util.find_spec('ghost_ships.common.runtime'),
                             'selected runtime path resolver is missing')
        from ghost_ships.common.runtime import resolve_runtime_paths
        root = 'hdfs:///user/test/ghost-ships/'
        paths = resolve_runtime_paths({'data_root': root,
                                       'streaming': {'checkpoint_suffix': 'checkpoints/live'}})
        for layer in ('raw', 'bronze', 'silver', 'gold', 'reference', 'checkpoints'):
            self.assertEqual(paths[layer], root + layer)
        self.assertEqual(paths['stream_checkpoint'], root + 'checkpoints/live')


class TestPackageBuild(unittest.TestCase):
    def test_runtime_verifier_explains_selected_cluster_contract(self):
        result = subprocess.run([sys.executable, str(ROOT / 'scripts/verify_runtime.py'), '--help'],
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('--data-root', result.stdout)
        self.assertIn('--package-sha256', result.stdout)

    def test_archive_imports_project_without_worktree_on_pythonpath(self):
        with tempfile.TemporaryDirectory() as temp:
            archive = Path(temp) / 'ghost_ships.zip'
            result = subprocess.run([sys.executable, str(ROOT / 'scripts/build_package.py'),
                                     '--output', str(archive)], capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            with zipfile.ZipFile(archive) as z:
                self.assertIn('ghost_ships/common/io.py', z.namelist())
                self.assertFalse(any('__pycache__' in p or '.env' in p for p in z.namelist()))
            code = ('import sys; sys.path.insert(0, sys.argv[1]); '
                    'from ghost_ships.common.io import lake_path; '
                    'print(lake_path({"data_root":"hdfs:///user/test/smoke"},"bronze"))')
            isolated = subprocess.run([sys.executable, '-I', '-c', code, str(archive)],
                                      cwd=temp, capture_output=True, text=True)
            self.assertEqual(isolated.returncode, 0, isolated.stderr)
            self.assertEqual(isolated.stdout.strip(), 'hdfs:///user/test/smoke/bronze')
