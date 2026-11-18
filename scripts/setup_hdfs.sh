#!/usr/bin/env bash
# Opt-in HDFS upload helper. Does not verify cluster compatibility or manifests.
set -euo pipefail
if [ "${1:-}" != "--sample" ]; then
  printf '%s\n' 'Usage: bash scripts/setup_hdfs.sh --sample' >&2
  exit 2
fi
command -v hdfs >/dev/null || { printf '%s\n' 'HDFS CLI unavailable (GS-01).' >&2; exit 2; }
shopt -s nullglob
FILES=()
for file in data/raw/*; do
  [ -f "$file" ] && FILES+=("$file")
done
if [ "${#FILES[@]}" -eq 0 ]; then
  printf '%s\n' 'No local sample; complete GS-02 first. No HDFS changes made.' >&2
  exit 2
fi
BASE="${HDFS_BASE:-hdfs:///ghost-ships}"
for layer in raw bronze silver gold; do
  hdfs dfs -mkdir -p "$BASE/$layer"
done
# No -f: an existing raw object must not be silently overwritten.
hdfs dfs -put "${FILES[@]}" "$BASE/raw/"
hdfs dfs -ls -h "$BASE"
