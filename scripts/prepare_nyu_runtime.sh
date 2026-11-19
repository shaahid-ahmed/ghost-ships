#!/usr/bin/env bash
# Run ON NYU Dataproc, inside the uploaded runtime bundle directory.
# Installs only the hash-locked application dependency in a private venv.
# Spark/Hadoop stay supplied by the cluster. Never use sudo or system pip.
set -euo pipefail
BASE="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
cd "$BASE"
# NYU's Debian image lacks ensurepip; existing system pip can target a pip-free venv.
python3 -m venv --without-pip --copies environment
python3 -m pip --python ./environment/bin/python install --require-hashes -r requirements-core.lock
python3 -m pip --python ./environment/bin/python check
python3 -m pip --python ./environment/bin/python freeze --all > environment.freeze.txt
# The nodes use the same Linux/Python image; verify the archived interpreter in real workers.
tar -czf environment.tar.gz -C environment .
sha256sum environment.tar.gz requirements-core.lock
