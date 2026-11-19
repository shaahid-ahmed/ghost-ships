#!/usr/bin/env python3
"""Build the project-only --py-files ZIP; external dependencies use the locked environment.

Only Python source under src/ghost_ships is included: no raw data, credentials, caches or
local environment. Source hashes identify the exact packaged tree independently of Git.
"""
import argparse
import hashlib
import json
from pathlib import Path
import zipfile

ROOT = Path(__file__).resolve().parents[1]


def build(output):
    source = ROOT / 'src'
    files = sorted(p for p in (source / 'ghost_ships').rglob('*.py')
                   if '__pycache__' not in p.parts)
    if not files:
        raise ValueError('project package has no Python sources')
    manifest = {}
    output = Path(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(output, 'w', compression=zipfile.ZIP_DEFLATED) as archive:
        for path in files:
            if path.is_symlink():
                raise ValueError(f'package symlinks are not allowed: {path}')
            name = path.relative_to(source).as_posix()
            content = path.read_bytes()
            entry = zipfile.ZipInfo(name, date_time=(2024, 1, 1, 0, 0, 0))
            entry.compress_type = zipfile.ZIP_DEFLATED
            entry.external_attr = 0o100644 << 16
            archive.writestr(entry, content)
            manifest[name] = hashlib.sha256(content).hexdigest()
        archive.writestr(zipfile.ZipInfo('ghost_ships_package_manifest.json',
                                         date_time=(2024, 1, 1, 0, 0, 0)),
                         json.dumps(manifest, sort_keys=True))
    return {'path': str(output), 'sha256': hashlib.sha256(output.read_bytes()).hexdigest(),
            'modules': len(files), 'source_sha256': manifest}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', default='build/ghost_ships.zip')
    args = parser.parse_args()
    print(json.dumps(build(args.output), sort_keys=True))


if __name__ == '__main__':
    main()
