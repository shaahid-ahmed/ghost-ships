#!/usr/bin/env bash
# GS-05 bounded one-day silver on YARN/HDFS. Run ON the Dataproc master.
# Uploads a local typed bronze day to HDFS (no-clobber), runs the silver
# projection on YARN, reads both branches back, then saves the YARN status so
# the application id can be independently confirmed SUCCEEDED. One bounded day;
# not a published selected-snapshot lake and not annual-capacity evidence.
set -euo pipefail

HOME_HDFS="/user/${USER}"
BASE="${HOME_HDFS}/ghost-ships"
SNAPSHOT="99d28685210d94b39ff74b4ac003fd4aa7b195e752061bef5c71ce25a7c00f70"
SHA="43bf674d62fddb69251f891fa2e3d92bcc98b3e764298130a5827b3be62d382d"
DAY="2024-01-02"
EXPECT_HEARD=7292731
EXPECT_POS=7292731
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"

LOCAL_BRONZE="${HOME}/gs05/bronze.parquet"
BRONZE_DIR="${BASE}/typed-bronze/${SNAPSHOT}/date=${DAY}"
BRONZE_HDFS="${BRONZE_DIR}/bronze.parquet"
RUN_DIR="${BASE}/silver-runs/${STAMP}"
RECEIPT="${HOME}/gs05/receipt-${STAMP}.json"
STATUS="${HOME}/gs05/yarn-status-${STAMP}.txt"

echo "## ensure typed bronze on HDFS"
hdfs dfs -mkdir -p "${BRONZE_DIR}"
if hdfs dfs -test -e "${BRONZE_HDFS}"; then
  echo "bronze already on HDFS: ${BRONZE_HDFS}"
else
  hdfs dfs -put -f "${LOCAL_BRONZE}" "${BRONZE_HDFS}"
fi
echo "bronze bytes on HDFS: $(hdfs dfs -du -s "${BRONZE_HDFS}" | awk '{print $1}')"

echo "## submit silver projection on YARN -> ${RUN_DIR}"
export PYTHONPATH="${HOME}/gs05/ghost_ships.zip:${PYTHONPATH:-}"
spark-submit --master yarn --deploy-mode client \
  --py-files "${HOME}/gs05/ghost_ships.zip" \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.executor.instances=4 --conf spark.executor.cores=2 \
  --conf spark.executor.memory=4g --conf spark.dynamicAllocation.enabled=false \
  "${HOME}/gs05/gs05_silver_day_yarn.py" \
    --bronze "hdfs://${BRONZE_HDFS}" --out "hdfs://${RUN_DIR}" \
    --source-date "${DAY}" --source-sha256 "${SHA}" --source-snapshot "${SNAPSHOT}" \
    --max-records 10000000 --expected-heard-at "${EXPECT_HEARD}" \
    --expected-positions "${EXPECT_POS}" --receipt "${RECEIPT}"

APP="$(python3 -c "import json;print(json.load(open('${RECEIPT}'))['application_id'])")"
echo "## saving YARN status for ${APP}"
yarn application -status "${APP}" > "${STATUS}" 2>/dev/null || true

echo "## HDFS silver tree"
hdfs dfs -ls -R "${RUN_DIR}" | grep -vE '\.crc' | sed -n '1,30p'
echo "## output bytes"
hdfs dfs -du -s -h "${RUN_DIR}"
echo "## RECEIPT"; cat "${RECEIPT}"
echo "## YARN STATUS"; cat "${STATUS}"
