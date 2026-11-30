# GS-13 one-day YARN/HDFS raw-Parquet capacity probe

**Measured 2026-11-28 UTC.** Application `application_1788279331828_8979`
independently read back as `FINISHED/SUCCEEDED`. This is a bounded experiment,
not a completed GS-05 lake, not a detector run, and **not** full-year capacity
approval. Machine-readable result: [cluster_capacity_probe.json](cluster_capacity_probe.json).

## Input and artifact identity

Only 2024-01-02 was downloaded on the Dataproc master, using a conditional whole-file
GET for the HEAD-observed ETag `0x8DE89A885561B42`, a hard 198,321,651-byte cap,
SHA-256 `43bf674d62fddb69251f891fa2e3d92bcc98b3e764298130a5827b3be62d382d`
and `zstd -t`. The HDFS raw object was read back and the same SHA-256 verified.
Output and input remain under the unique user-owned HDFS root:
`hdfs://nyu-dataproc-m/user/sn4272_nyu_edu/ghost-ships/capacity/probe-20261128T010717Z`.
Nothing was overwritten or deleted. The submitted script and project ZIP matched local
SHA-256s before execution (listed in the JSON evidence). Driver and one executor
were resource-capped; application status was checked separately after exit.

From a private directory on the Dataproc master containing the verified
`ghost_ships.zip` and `capacity_probe.py`, with the *already verified* source
uploaded under that run root, the bounded command was:

```bash
PYSPARK_DRIVER_PYTHON=python3 PYSPARK_PYTHON=python3 \
spark-submit --master yarn --deploy-mode client \
  --num-executors 1 --executor-cores 2 --executor-memory 2g --driver-memory 2g \
  --conf spark.dynamicAllocation.enabled=false --conf spark.ui.enabled=false \
  --conf spark.yarn.maxAppAttempts=1 \
  --py-files ghost_ships.zip capacity_probe.py \
  --root hdfs://nyu-dataproc-m/user/sn4272_nyu_edu/ghost-ships/capacity/probe-20261128T010717Z \
  --source hdfs://nyu-dataproc-m/user/sn4272_nyu_edu/ghost-ships/capacity/probe-20261128T010717Z/raw/ais-2024-01-02.csv.zst \
  --output hdfs://nyu-dataproc-m/user/sn4272_nyu_edu/ghost-ships/capacity/probe-20261128T010717Z/bronze-raw-strings \
  --expected-rows 7292731 \
  --source-sha256 43bf674d62fddb69251f891fa2e3d92bcc98b3e764298130a5827b3be62d382d \
  --evidence capacity-evidence.json
```

**Reproduction must use a new unique root**, never rerun over the retained output.
The job checks the physical header, materializes an input count, writes 17 *string*
columns with zstd Parquet compression, then materializes a Parquet read-back count.
It records HDFS logical/physical bytes, replication and app ID. Elapsed 79.97 s
includes count/write/read-back but excludes the NOAA download, source verification
and upload to HDFS; one winter day and a single worker do not support an annual
throughput claim. QC, receipts, quarantine, silver, gold, snapshots, spill and
30% reserved headroom are still unmeasured. Do not use these bytes to approve
bulk download or 366-day execution.
