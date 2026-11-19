#!/usr/bin/env bash
# Opt-in HDFS upload helper. Does not verify cluster compatibility or manifests.
# Requires a fully-qualified HDFS root (e.g. hdfs://nyu-dataproc-m/user/USER/ghost-ships).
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
BASE="${HDFS_BASE:-}"
if [ -z "$BASE" ]; then
  if [ -f configs/config.yaml ]; then
    BASE=$(python3 -c "import yaml; print(yaml.safe_load(open('configs/config.yaml')).get('data_root',''))" 2>/dev/null || true)
  fi
fi
if [ -z "$BASE" ] || ! [[ "$BASE" =~ ^hdfs://[^/]+/ ]] || [[ "$BASE" == *"?"* ]] || [[ "$BASE" == *"#"* ]]; then
  printf '%s\n' 'HDFS_BASE must be a fully-qualified hdfs://NAMENODE/... URI (e.g. hdfs://nyu-dataproc-m/user/USER/ghost-ships). Set HDFS_BASE or data_root in configs/config.yaml.' >&2
  exit 2
fi
for layer in raw bronze silver gold; do
  hdfs dfs -mkdir -p "$BASE/$layer"
done
# No -f: an existing raw object must not be silently overwritten.
hdfs dfs -put "${FILES[@]}" "$BASE/raw/"
hdfs dfs -ls -h "$BASE"
