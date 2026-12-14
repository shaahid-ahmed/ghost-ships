#!/usr/bin/env bash
# GS-08 bounded one-day identity/position-evidence run on YARN from a persisted GS-05
# silver/positions day.
# Run ON the Dataproc master from a private work directory holding:
#   ghost_ships.zip       (python3 scripts/build_package.py --output ghost_ships.zip)
#   gs08_silver_day.py    (scripts/gs08_silver_day.py)
#   config.yaml           (configs/config.yaml at the commit being run)
#
#   POSITIONS=hdfs:///user/<you>/ghost-ships/silver-runs/<stamp>/positions \
#   CODE_SHA=<git commit> bash run_gs08_silver_yarn.sh
#
# MAX_ROWS (default 8,000,000) bounds the reader; raise it if a real day ever exceeds that
# (GS-05's published 2024-01-02 day is 7,292,731 rows, unlike GS-07's box/speed-filtered input)
#
# POSITIONS is the positions branch written by the GS-05 silver run; its path is recorded in
# docs/gs05_silver_day_yarn_run.json (output_run_dir + /positions). Outputs go to a new
# run-<stamp>/ directory: receipt.json (identifier-free, may be committed after review),
# events.jsonl (vessel identifiers: keep private, never commit) and yarn-status.txt.
# One bounded day; not a full-year run, not a cross-window/cross-day (GS-09) replay, and not
# a calibrated-threshold run.
set -euo pipefail

POSITIONS="${POSITIONS:?set POSITIONS to the hdfs:// silver/positions day}"
DAY="${DAY:-2024-01-02}"
CODE_SHA="${CODE_SHA:-unknown}"
# GS-05's published day is 7,292,731 rows; the reader's own default (2,000,000) is sized for a
# box/speed-filtered study day like GS-07's, not a full unfiltered day, which is what GS-08 reads.
MAX_ROWS="${MAX_ROWS:-8000000}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT="run-${STAMP}"

die() { echo "error: $*" >&2; exit 1; }
for f in ghost_ships.zip gs08_silver_day.py config.yaml; do
  [ -f "$f" ] || die "missing $f in $(pwd)"
done
hdfs dfs -test -d "${POSITIONS}" || die "positions day not found: ${POSITIONS}"
mkdir "${OUT}"

echo "## GS-08 identity evidence on YARN: ${POSITIONS} (${DAY}) -> $(pwd)/${OUT}"
rc=0
PYTHONPATH="$(pwd)/ghost_ships.zip:${PYTHONPATH:-}" spark-submit --master yarn --deploy-mode client \
  --py-files ghost_ships.zip \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.executor.instances=4 --conf spark.executor.cores=2 \
  --conf spark.executor.memory=4g --conf spark.driver.memory=6g \
  --conf spark.dynamicAllocation.enabled=false \
  gs08_silver_day.py \
    --positions "${POSITIONS}" --source-date "${DAY}" \
    --config config.yaml --code-sha "${CODE_SHA}" --max-rows "${MAX_ROWS}" \
    --receipt "${OUT}/receipt.json" --events "${OUT}/events.jsonl" || rc=$?

[ -f "${OUT}/receipt.json" ] || die "no receipt written (driver exit ${rc})"
APP="$(python3 -c "import json,sys;print(json.load(open(sys.argv[1]))['application_id'])" "${OUT}/receipt.json")"
echo "## saving YARN status for ${APP}"
yarn application -status "${APP}" > "${OUT}/yarn-status.txt" 2>/dev/null || true
echo "## RECEIPT"; cat "${OUT}/receipt.json"
echo "## YARN STATUS"; cat "${OUT}/yarn-status.txt"
exit "${rc}"
