#!/usr/bin/env bash
# GS-06 Q1 detector on NYU Dataproc: Spark on YARN over raw daily files on HDFS.
#
# Run on the Dataproc master from a private directory holding ghost_ships.zip
# (scripts/build_package.py), q1_spark_yarn.py and q1_spec.json (scripts/q1_yarn_parity.py spec).
# Missing daily files are downloaded from the NOAA URLs in the spec; every day is checked against
# the spec's SHA-256 and with zstd -t, uploaded to a NEW fully-qualified HDFS root and hashed again
# after read-back. Nothing existing is overwritten or deleted.
#
#   bash run_q1_spark_yarn.sh \
#     --root hdfs://nyu-dataproc-m/user/NETID_nyu_edu/ghost-ships/q1-spark/run-UNIQUE \
#     --spec q1_spec.json [--partitions 64] [--executors N] [--executor-memory 2g] [--overhead 1g]
#
# These checks are the runner's attestation. The evidence the comparison relies on is produced by
# the Spark job itself: each task hashes the exact bytes it parses, and the job fails unless those
# hashes equal the spec's, before detection and again after output. Each task holds one compressed
# day (~200 MB) in its Python worker, hence the extra executor memory overhead.
# Writes q1-yarn-events.jsonl (vessel identifiers: keep private), q1-yarn-summary.json and
# q1-yarn-runner.json here; compare on your laptop with scripts/q1_yarn_parity.py compare.
set -euo pipefail
trap 's=$?; [ $s -eq 0 ] || echo "q1 spark: stopped at line $LINENO (exit $s)" >&2' EXIT

ROOT="" SPEC="" PARTITIONS=64 EXECUTORS="" EXEC_MEM="" OVERHEAD="1g"
while [ $# -gt 0 ]; do
  case "$1" in
    --root) ROOT=$2; shift 2 ;;
    --spec) SPEC=$2; shift 2 ;;
    --partitions) PARTITIONS=$2; shift 2 ;;
    --executors) EXECUTORS=$2; shift 2 ;;
    --executor-memory) EXEC_MEM=$2; shift 2 ;;
    --overhead) OVERHEAD=$2; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
die() { echo "q1 spark: $*" >&2; exit 2; }
[ -n "$ROOT" ] && [ -n "$SPEC" ] || die "missing --root or --spec (see header)"
[[ "$ROOT" =~ ^hdfs://[^/]+/user/[^/]+/.+ ]] && [[ "$ROOT" != *".."* ]] && [[ "$ROOT" != */ ]] \
  || die "--root must be hdfs://NAMENODE/user/YOU/... (fully qualified, under your home, no trailing /)"
[[ "$PARTITIONS" =~ ^[1-9][0-9]*$ ]] || die "--partitions must be a positive integer"
for f in ghost_ships.zip q1_spark_yarn.py "$SPEC"; do [ -f "$f" ] || die "missing $f in $(pwd)"; done
for t in hdfs spark-submit sha256sum zstd python3 curl; do command -v "$t" >/dev/null || die "$t not available"; done
if hdfs dfs -test -e "$ROOT"; then die "$ROOT already exists; use a new unique run root"; fi
SPEC_SHA=$(sha256sum "$SPEC" | cut -d' ' -f1)
echo "spec $SPEC sha256 $SPEC_SHA"
mapfile -t DAYS < <(python3 -c 'import json, sys
s = json.load(open(sys.argv[1]))
for d, f in sorted(s["files"].items()):
    print(d, f["name"], f["sha256"], f["url"])' "$SPEC")
[ "${#DAYS[@]}" -ge 1 ] || die "spec lists no files"

hdfs dfs -mkdir -p "$ROOT/raw"
: > uploaded.txt  # this run's uploads only
for line in "${DAYS[@]}"; do
  read -r DAY NAME SHA URL <<<"$line"
  [[ "$NAME" == "ais-$DAY.csv.zst" && "$SHA" =~ ^[0-9a-f]{64}$ ]] || die "bad spec entry: $line"
  if [ ! -f "$NAME" ]; then
    echo "downloading $NAME..."
    curl -fsSL --retry 3 -o "$NAME.part" "$URL"
    mv "$NAME.part" "$NAME"
  fi
  echo "verifying and uploading $NAME..."
  [ "$(sha256sum "$NAME" | cut -d' ' -f1)" = "$SHA" ] || die "$NAME: SHA-256 differs from the spec"
  zstd -q -t "$NAME" || die "$NAME: zstd integrity test failed"
  hdfs dfs -put "$NAME" "$ROOT/raw/$NAME"
  [ "$(hdfs dfs -cat "$ROOT/raw/$NAME" | sha256sum | cut -d' ' -f1)" = "$SHA" ] || die "$NAME: HDFS read-back SHA-256 differs"
  echo "$DAY $NAME" >> uploaded.txt
done

CONF=(--conf spark.sql.session.timeZone=UTC --conf "spark.executor.memoryOverhead=$OVERHEAD")
[ -z "$EXECUTORS" ] || CONF+=(--num-executors "$EXECUTORS")
[ -z "$EXEC_MEM" ] || CONF+=(--executor-memory "$EXEC_MEM")
echo "submitting to YARN..."
spark-submit --master yarn --deploy-mode client --py-files ghost_ships.zip "${CONF[@]}" \
  q1_spark_yarn.py --spec "$SPEC" --input "$ROOT/raw" --output "$ROOT/out" \
  --summary q1-yarn-summary.json --partitions "$PARTITIONS" 2>&1 | tee spark.log
hdfs dfs -test -e "$ROOT/out/events/_SUCCESS" || die "the Spark job did not write _SUCCESS"
hdfs dfs -cat "$ROOT/out/events/part-*" > q1-yarn-events.jsonl

python3 - "$ROOT" "$SPEC" "$SPEC_SHA" "$PARTITIONS" <<'PYEOF'
import hashlib, json, re, sys
root, spec_path, spec_sha, partitions = sys.argv[1:]
spec = json.load(open(spec_path))
uploaded = dict(line.split() for line in open("uploaded.txt"))
days = {d: {"file": f["name"], "sha256": f["sha256"], "url": f["url"],
            "checks": ["sha256 vs spec", "zstd -t", "HDFS read-back sha256"],
            "uploaded_as": f"{root}/raw/{uploaded[d]}"} for d, f in sorted(spec["files"].items())}
log = open("spark.log").read()
events = open("q1-yarn-events.jsonl", "rb").read()
runner = {"scope": "GS-06 Q1 pilot on Spark/YARN: runner attestation (download, checks, upload)",
          "hdfs_root": root, "spec_sha256": spec_sha, "source_snapshot": spec["source_snapshot"],
          "days": days, "shuffle_partitions": int(partitions),
          "applications_in_log": sorted(set(re.findall(r"application_\d+_\d+", log))),
          "events_lines": events.count(b"\n"), "events_file_sha256": hashlib.sha256(events).hexdigest()}
json.dump(runner, open("q1-yarn-runner.json", "w"), indent=2, sort_keys=True)
print(json.dumps({k: runner[k] for k in ("hdfs_root", "applications_in_log", "events_lines")}, indent=2))
PYEOF
echo "done: copy q1-yarn-events.jsonl, q1-yarn-summary.json and q1-yarn-runner.json to your laptop"
