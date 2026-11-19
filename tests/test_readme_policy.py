"""Exercise the README-per-PR rule against real temporary Git histories."""
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / 'scripts/check_readme_update.py'


class TestReadmePolicy(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.repo = Path(self.tmp.name)
        self.git('init', '-q', '-b', 'main')
        self.git('config', 'user.name', 'README policy test')
        self.git('config', 'user.email', 'test@example.invalid')
        self.git('config', 'commit.gpgsign', 'false')
        self.git('config', 'core.hooksPath', '/dev/null')
        (self.repo / 'README.md').write_text('# Example\n\nInitial status.\n')
        self.commit()
        self.base = self.git('rev-parse', 'HEAD').strip()

    def git(self, *args):
        return subprocess.run(['git', *args], cwd=self.repo, check=True,
                              capture_output=True, text=True).stdout

    def commit(self):
        self.git('add', '--all')
        self.git('commit', '-qm', 'test fixture')

    def check_policy(self, base=None):
        return subprocess.run([sys.executable, str(SCRIPT), '--base', base or self.base,
                               '--head', 'HEAD'], cwd=self.repo, capture_output=True, text=True)

    def test_code_only_pr_fails(self):
        (self.repo / 'module.py').write_text('VALUE = 1\n')
        self.commit()
        result = self.check_policy()
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn('README.md', result.stdout + result.stderr)

    def test_readme_update_passes(self):
        (self.repo / 'README.md').write_text('# Example\n\nVerified new capability and limits.\n')
        self.commit()
        result = self.check_policy()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_deleted_readme_fails(self):
        (self.repo / 'README.md').unlink()
        self.commit()
        result = self.check_policy()
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)

    def test_whitespace_only_update_fails(self):
        (self.repo / 'README.md').write_text('# Example\n\nInitial status.\n\n  \n')
        self.commit()
        result = self.check_policy()
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)

    def test_empty_readme_fails(self):
        (self.repo / 'README.md').write_text('')
        self.commit()
        result = self.check_policy()
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)

    def test_uncommitted_readme_cannot_satisfy_pr(self):
        (self.repo / 'module.py').write_text('VALUE = 1\n')
        self.commit()
        (self.repo / 'README.md').write_text('# Uncommitted update\n')
        result = self.check_policy()
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)

    def test_uses_merge_base_not_unrelated_target_updates(self):
        self.git('checkout', '-qb', 'feature')
        (self.repo / 'module.py').write_text('VALUE = 1\n')
        self.commit()
        self.git('checkout', '-q', 'main')
        (self.repo / 'README.md').write_text('# Updated by another PR on main\n')
        self.commit()
        self.git('checkout', '-q', 'feature')
        result = self.check_policy('main')
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)

    def test_missing_ref_fails_closed(self):
        result = self.check_policy('missing-branch')
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
