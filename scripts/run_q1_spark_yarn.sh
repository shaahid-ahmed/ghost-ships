#!/usr/bin/env bash
# GS-06 Q1 detector on NYU Dataproc: Spark on YARN over raw daily files on HDFS.
#
# Run on the Dataproc master from a private directory holding ghost_ships.zip
# (scripts/build_package.py), q1_spark_yarn.py and q1_spec.json (scripts/q1_yarn_parity.py spec).
# Missing daily files are downloaded from the NOAA URLs in the spec; every day is then checked
# against the spec's SHA-256, tested with zstd -t, its first line checked against the frozen 2024
# header and its line framing checked with the GS-05 reader (Spark splits text on newlines), and
# uploaded to a NEW fully-qualified HDFS root, where it is read back and hashed again. Nothing
# existing is overwritten or deleted.
#
#   bash run_q1_spark_yarn.sh \
#     --root hdfs://nyu-dataproc-m/user/NETID_nyu_edu/ghost-ships/q1-spark/run-UNIQUE \
#     --spec q1_spec.json [--partitions 64] [--executors N] [--executor-memory 4g] [--decompress]
#
# --decompress uploads plain .csv (decompressed on the fly) instead of .csv.zst, for a cluster
# whose Spark cannot read zstd; the read-back check then hashes the decompressed text.
# Writes q1-yarn-events.jsonl (vessel identifiers: keep private), q1-yarn-summary.json and
# q1-yarn-runner.json here; compare on your laptop with scripts/q1_yarn_parity.py compare.
set -euo pipefail
trap 's=$?; [ $s -eq 0 ] || echo "q1 spark: stopped at line $LINENO (exit $s)" >&2' EXIT

ROOT="" SPEC="" PARTITIONS=64 EXECUTORS="" EXEC_MEM="" DECOMPRESS=0
while [ $# -gt 0 ]; do
  case "$1" in
    --root) ROOT=$2; shift 2 ;;
    --spec) SPEC=$2; shift 2 ;;
    --partitions) PARTITIONS=$2; shift 2 ;;
    --executors) EXECUTORS=$2; shift 2 ;;
    --executor-memory) EXEC_MEM=$2; shift 2 ;;
    --decompress) DECOMPRESS=1; shift ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
die() { echo "q1 spark: $*" >&2; exit 2; }
[ -n "$ROOT" ] && [ -n "$SPEC" ] || die "missing --root or --spec (see header)"
[[ "$ROOT" =~ ^hdfs://[^/]+/user/[^/]+/.+ ]] && [[ "$ROOT" != *".."* ]] || die "--root must be hdfs://NAMENODE/user/YOU/... (fully qualified, under your home)"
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
SUFFIX=".csv.zst"; [ "$DECOMPRESS" -eq 0 ] || SUFFIX=".csv"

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
  echo "verifying $NAME..."
  [ "$(sha256sum "$NAME" | cut -d' ' -f1)" = "$SHA" ] || die "$NAME: SHA-256 differs from the spec"
  zstd -q -t "$NAME" || die "$NAME: zstd integrity test failed"
  zstd -q -d -c "$NAME" | python3 -c 'import csv, io, json, sys
sys.path.insert(0, "ghost_ships.zip")
from ghost_ships.detectors import coverage_grid as g
from ghost_ships.ingest.validation import HEADER
text = io.TextIOWrapper(sys.stdin.buffer, encoding="utf-8", errors="replace", newline="")  # oracle decode
first = text.readline()
if next(csv.reader([first]), None) != HEADER:
    raise SystemExit(sys.argv[1] + ": first line is not the frozen 2024 header")
class Replay:  # give the header line back to the framing check
    def __init__(self, first, rest):
        self.first, self.rest = first, rest
    def readline(self, size=-1):
        if self.first is not None:
            line, self.first = self.first, None
            return line
        return self.rest.readline(size)
print(json.dumps(g.require_line_framed(Replay(first, text), sys.argv[1])))' "$NAME" > "framing-$DAY.json" \
    || die "$NAME: header or line framing check failed; not uploaded"
  cat "framing-$DAY.json"
  if [ "$DECOMPRESS" -eq 0 ]; then
    hdfs dfs -put "$NAME" "$ROOT/raw/$NAME"
    [ "$(hdfs dfs -cat "$ROOT/raw/$NAME" | sha256sum | cut -d' ' -f1)" = "$SHA" ] || die "$NAME: HDFS read-back SHA-256 differs"
    echo "$DAY $NAME" >> uploaded.txt
  else
    PLAIN_SHA=$(zstd -q -d -c "$NAME" | sha256sum | cut -d' ' -f1)
    zstd -q -d -c "$NAME" | hdfs dfs -put - "$ROOT/raw/ais-$DAY.csv"
    [ "$(hdfs dfs -cat "$ROOT/raw/ais-$DAY.csv" | sha256sum | cut -d' ' -f1)" = "$PLAIN_SHA" ] || die "ais-$DAY.csv: HDFS read-back SHA-256 differs"
    echo "$DAY ais-$DAY.csv $PLAIN_SHA" >> uploaded.txt
  fi
done

CONF=(--conf spark.sql.session.timeZone=UTC)
[ -z "$EXECUTORS" ] || CONF+=(--num-executors "$EXECUTORS")
[ -z "$EXEC_MEM" ] || CONF+=(--executor-memory "$EXEC_MEM")
echo "submitting to YARN..."
spark-submit --master yarn --deploy-mode client --py-files ghost_ships.zip "${CONF[@]}" \
  q1_spark_yarn.py --spec "$SPEC" --input "$ROOT/raw" --suffix "$SUFFIX" --output "$ROOT/out" \
  --summary q1-yarn-summary.json --partitions "$PARTITIONS" 2>&1 | tee spark.log
hdfs dfs -test -e "$ROOT/out/events/_SUCCESS" || die "the Spark job did not write _SUCCESS"
hdfs dfs -cat "$ROOT/out/events/part-*" > q1-yarn-events.jsonl

python3 - "$ROOT" "$SPEC" "$SPEC_SHA" "$SUFFIX" "$PARTITIONS" "$DECOMPRESS" <<'PYEOF'
import hashlib, json, re, sys
root, spec_path, spec_sha, suffix, partitions, decompress = sys.argv[1:]
spec = json.load(open(spec_path))
uploaded = {}
for line in open("uploaded.txt"):
    parts = line.split()
    uploaded[parts[0]] = {"uploaded_as": f"{root}/raw/{parts[1]}"} | ({"uploaded_sha256": parts[2]} if len(parts) > 2 else {})
days = {}
for d, f in sorted(spec["files"].items()):
    checks = ["sha256 vs spec", "zstd -t", "first line = frozen header", "line framing (GS-05 reader)",
              "HDFS read-back sha256"]
    days[d] = {"file": f["name"], "sha256": f["sha256"], "url": f["url"], "checks": checks,
               "framing": json.load(open(f"framing-{d}.json"))} | uploaded[d]
log = open("spark.log").read()
apps = sorted(set(re.findall(r"application_\d+_\d+", log)))
events = open("q1-yarn-events.jsonl", "rb").read()
runner = {"scope": "GS-06 Q1 pilot on Spark/YARN: runner record (download, checks, upload)",
          "hdfs_root": root, "spec_sha256": spec_sha, "source_snapshot": spec["source_snapshot"],
          "days": days, "suffix": suffix, "decompressed_upload": decompress == "1",
          "shuffle_partitions": int(partitions), "applications_in_log": apps,
          "events_lines": events.count(b"\n"), "events_file_sha256": hashlib.sha256(events).hexdigest()}
json.dump(runner, open("q1-yarn-runner.json", "w"), indent=2, sort_keys=True)
print(json.dumps({k: runner[k] for k in ("hdfs_root", "applications_in_log", "events_lines")}, indent=2))
PYEOF
rm -f uploaded.txt 2>/dev/null || true
echo "done: copy q1-yarn-events.jsonl, q1-yarn-summary.json and q1-yarn-runner.json to your laptop"
