#!/usr/bin/env python3
"""Require a nonempty, content-changing README.md update in each PR's committed diff.

Compare head against the merge base, not unrelated changes that landed on the target.
This checks that README changed; reviewers still check accuracy and relevance.
"""
import argparse
import subprocess
import sys


def git(*args):
    return subprocess.run(['git', *args], text=True, capture_output=True, check=True).stdout


def readme_at(commit):
    result = subprocess.run(['git', 'show', f'{commit}:README.md'],
                            text=True, capture_output=True)
    return result.stdout if result.returncode == 0 else ''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base', required=True)
    parser.add_argument('--head', default='HEAD')
    args = parser.parse_args()
    try:
        base = git('rev-parse', '--verify', '--end-of-options', f'{args.base}^{{commit}}').strip()
        head = git('rev-parse', '--verify', '--end-of-options', f'{args.head}^{{commit}}').strip()
        ancestor = git('merge-base', base, head).strip()
        before = ' '.join(readme_at(ancestor).split())
        after = ' '.join(readme_at(head).split())
        if not after or before == after:
            print('FAIL: every PR must update README.md content. Describe the changed status, '
                  'usage, limitations or contribution guidance; whitespace-only edits do not count.',
                  file=sys.stderr)
            return 1
        print('PASS: README.md has a committed content update in this PR.')
        return 0
    except (subprocess.CalledProcessError, OSError) as exc:
        print(f'FAIL: cannot verify README.md update: {exc}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
