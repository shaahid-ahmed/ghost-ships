#!/usr/bin/env bash
# GS-06 coverage grid on NYU Dataproc: two Hadoop Streaming jobs over one verified source day.
#
# Run on the Dataproc master from a private directory holding: ghost_ships.zip
# (scripts/build_package.py), jobs/coverage_grid/{dedup,count}_{mapper,reducer}.py and the
# verified daily file. ROOT must be a NEW fully-qualified HDFS path under your user home;
# nothing existing is overwritten or deleted.
#
#   bash run_coverage_grid_hadoop.sh \
#     --root hdfs://nyu-dataproc-m/user/NETID_nyu_edu/ghost-ships/coverage-grid/run-UNIQUE \
#     --source ./ais-2024-02-05.csv.zst --sha256 <manifest sha256> \
#     --cell-deg 0.1 --bin-minutes 15 [--reducers 2] [--streaming-jar PATH]
#
# Streaming splits COMBINER output into key/value with the REDUCE output setting (default 1 field),
# so stream.num.reduce.output.key.fields must equal the map key fields or the shuffle groups by
# cell_lat alone (seen on YARN 2026-12-04: 823 reduce groups, duplicates not removed).
# Job 1 (dedup): mapper keys every kept row by (cell_lat, cell_lon, bin, mmsi); combiner and
# reducer keep one copy. Job 2 (count): mapper emits (cell, bin, 1); combiner and reducer sum.
# Hadoop reads .csv.zst through its zstd codec; a .zst file is not splittable, so one map task
# per day. Writes grid.tsv and coverage-grid-evidence.json here; compare on your laptop with
# scripts/coverage_grid_parity.py --hadoop-output grid.tsv.
set -euo pipefail
trap 's=$?; [ $s -eq 0 ] || echo "coverage grid: stopped at line $LINENO (exit $s)" >&2' EXIT

ROOT="" SOURCE="" SHA="" CELL="" BIN="" REDUCERS=2 JAR=""
while [ $# -gt 0 ]; do
  case "$1" in
    --root) ROOT=$2; shift 2 ;;
    --source) SOURCE=$2; shift 2 ;;
    --sha256) SHA=$2; shift 2 ;;
    --cell-deg) CELL=$2; shift 2 ;;
    --bin-minutes) BIN=$2; shift 2 ;;
    --reducers) REDUCERS=$2; shift 2 ;;
    --streaming-jar) JAR=$2; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
die() { echo "coverage grid: $*" >&2; exit 2; }
[ -n "$ROOT" ] && [ -n "$SOURCE" ] && [ -n "$SHA" ] && [ -n "$CELL" ] && [ -n "$BIN" ] || die "missing a required argument (see header)"
[[ "$ROOT" =~ ^hdfs://[^/]+/user/[^/]+/.+ ]] && [[ "$ROOT" != *".."* ]] || die "--root must be hdfs://NAMENODE/user/YOU/... (fully qualified, under your home)"
[[ "$SHA" =~ ^[0-9a-f]{64}$ ]] || die "--sha256 must be 64 lowercase hex characters"
NAME=$(basename "$SOURCE")
[[ "$NAME" =~ ^ais-[0-9]{4}-[0-9]{2}-[0-9]{2}\.csv\.zst$ ]] || die "source must be a NOAA daily file ais-YYYY-MM-DD.csv.zst"
for f in ghost_ships.zip dedup_mapper.py dedup_reducer.py count_mapper.py count_reducer.py; do
  [ -f "$f" ] || die "missing $f in $(pwd)"
done
for t in hdfs hadoop sha256sum zstd python3; do command -v "$t" >/dev/null || die "$t not available"; done
# NYU Dataproc (verified 2026-12-04): /usr/lib/hadoop/hadoop-streaming-3.3.6.jar
[ -n "$JAR" ] || JAR=$(ls /usr/lib/hadoop/hadoop-streaming-[0-9]*.jar "${HADOOP_HOME:-/nonexistent}"/hadoop-streaming-[0-9]*.jar \
  "${HADOOP_HOME:-/nonexistent}"/share/hadoop/tools/lib/hadoop-streaming-[0-9]*.jar /usr/lib/hadoop-mapreduce/hadoop-streaming*.jar 2>/dev/null | head -1 || true)
[ -n "$JAR" ] && [ -f "$JAR" ] || die "hadoop-streaming jar not found; pass --streaming-jar PATH"
echo "using $JAR"
if hdfs dfs -test -e "$ROOT"; then die "$ROOT already exists; use a new unique run root"; fi

echo "verifying $NAME locally..."
[ "$(sha256sum "$SOURCE" | cut -d' ' -f1)" = "$SHA" ] || die "local SHA-256 differs from --sha256"
zstd -q -t "$SOURCE" || die "zstd integrity test failed"
echo "checking CSV line framing with the GS-05 reader (Hadoop splits on newlines)..."
zstd -q -d -c "$SOURCE" | python3 -c 'import io, json, sys
sys.path.insert(0, "ghost_ships.zip")
from ghost_ships.detectors import coverage_grid as g
text = io.TextIOWrapper(sys.stdin.buffer, encoding="utf-8", errors="strict", newline="")
print(json.dumps(g.require_line_framed(text, sys.argv[1])))' "$NAME" > framing.json \
  || die "source day is not line-framed or not valid CSV; grid not computed"
cat framing.json
hdfs dfs -mkdir -p "$ROOT/raw"
hdfs dfs -put "$SOURCE" "$ROOT/raw/$NAME"
[ "$(hdfs dfs -cat "$ROOT/raw/$NAME" | sha256sum | cut -d' ' -f1)" = "$SHA" ] || die "HDFS read-back SHA-256 differs"

COMMON=(-D mapreduce.map.memory.mb=2048 -D mapreduce.reduce.memory.mb=2048 -D mapreduce.job.reduces="$REDUCERS"
        -files ghost_ships.zip,dedup_mapper.py,dedup_reducer.py,count_mapper.py,count_reducer.py)
echo "job 1: dedup (cell, bin, mmsi)..."
hadoop jar "$JAR" -D mapreduce.job.name="ghost-ships GS-06 coverage grid: dedup" \
  -D stream.num.map.output.key.fields=4 -D stream.num.reduce.output.key.fields=4 "${COMMON[@]}" \
  -mapper "python3 dedup_mapper.py --cell-deg $CELL --bin-minutes $BIN" \
  -combiner "python3 dedup_reducer.py --combiner" -reducer "python3 dedup_reducer.py" \
  -input "$ROOT/raw/$NAME" -output "$ROOT/dedup" 2>&1 | tee job1.log
echo "job 2: count distinct vessels per (cell, bin)..."
hadoop jar "$JAR" -D mapreduce.job.name="ghost-ships GS-06 coverage grid: count" \
  -D stream.num.map.output.key.fields=3 -D stream.num.reduce.output.key.fields=3 "${COMMON[@]}" \
  -mapper "python3 count_mapper.py" -combiner "python3 count_reducer.py" -reducer "python3 count_reducer.py" \
  -input "$ROOT/dedup" -output "$ROOT/grid" 2>&1 | tee job2.log
hdfs dfs -test -e "$ROOT/grid/_SUCCESS" || die "job 2 did not write _SUCCESS"
hdfs dfs -cat "$ROOT/grid/part-*" | LC_ALL=C sort > grid.tsv

python3 - "$ROOT" "$NAME" "$SHA" "$CELL" "$BIN" "$REDUCERS" "$JAR" <<'PYEOF'
import hashlib, json, re, sys
root, name, sha, cell, bins, reducers, jar = sys.argv[1:]
def app(log):
    ids = re.findall(r"application_\d+_\d+", open(log).read())
    return ids[0] if ids else None
def counters(log):
    text = open(log).read()
    return {k: int(v) for k, v in re.findall(r"^\s+(keyed|header|csv_error|wrong_field_count|unusable_receipt|"
                                             r"outside_source_date|no_valid_position|distinct_cell_bin_vessels)=(\d+)",
                                             text, re.M)}
sys.path.insert(0, "ghost_ships.zip")
from ghost_ships.detectors import coverage_grid as g
grid = g.read_grid(open("grid.tsv"))  # strict: duplicate/malformed/non-positive rows fail
ev = {"scope": "GS-06 coverage grid, Hadoop Streaming on YARN, one source day",
      "hdfs_root": root, "source": {"file": name, "sha256": sha, "checks": ["local sha256", "zstd -t", "HDFS read-back sha256"]},
      "params": {"cell_deg": float(cell), "bin_minutes": int(bins), "reducers": int(reducers)}, "streaming_jar": jar,
      "job1_application": app("job1.log"), "job2_application": app("job2.log"),
      "job1_counters": counters("job1.log"), "cell_bins": len(grid),
      "vessel_cell_bins": sum(grid.values()), "line_framing": json.load(open("framing.json")),
      "grid_tsv_sha256": hashlib.sha256(open("grid.tsv", "rb").read()).hexdigest()}
json.dump(ev, open("coverage-grid-evidence.json", "w"), indent=2, sort_keys=True)
print(json.dumps(ev, indent=2, sort_keys=True))
PYEOF
echo "done: grid.tsv and coverage-grid-evidence.json; check the applications with: yarn application -status <id>"
