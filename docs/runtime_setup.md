# GS-01 selected runtime and reproduction

The supported profile is **NYU Spark/YARN + HDFS + file-based replay**. Kafka/Mongo are
disabled in config. The old unverified Compose example is archived under
`docs/archive/docker-compose.unverified.yml`, not retained as a supported runtime entrypoint.
No required proposal question was removed; Q4 remains file replay. A future broker/container
profile needs its own dependency lock and integration evidence before being enabled.

## Locks and package distribution

- `requirements.txt` selects `requirements-core.lock` with `--require-hashes`.
  The only external Python dependency of the current core is PyYAML 6.0.3. The earlier broad
  design/development dependency list is preserved in `requirements-optional.in`; those
  unimplemented optional paths are not silently claimed to run.
- `configs/nyu-runtime.lock.json` pins the observed Python/Java/Spark/Hadoop/Scala/Py4J/
  vendored-cloudpickle versions plus SHA-256 for the provided Spark/Hadoop/Parquet/Avro/GCS
  artifacts used in this runtime. Never pip-install another Spark over the NYU distribution.
- `scripts/build_package.py` creates a deterministic source-only ZIP, with per-file hashes.
  It excludes raw data, local virtualenvs and credentials. Ship it using `--py-files`.
- `scripts/prepare_nyu_runtime.sh` creates a private Linux venv on NYU, installs the hashed
  core dependency and creates `environment.tar.gz` for Spark `--archives` distribution.
  NYU lacks ensurepip: it uses `venv --without-pip --copies` and system pip's `--python`
  option to target that venv, never sudo or system-site installation.

A fresh local venv installed the same hash lock and passed the unit suite. Actual YARN
workers also imported PyYAML 6.0.3 from the archived private environment. More dependencies
must extend the selected lock and pass worker tests in their feature PR, not silently rely
on a module that happens to be installed on the driver.

## Reproduce the verification

Authenticate locally with the NYU account (`gcloud auth login`). Source your own ignored
`.env.dataproc`; connection metadata is not authentication. Use a NEW unique HDFS smoke root
for each run; never reuse a production lake or overwrite retained artifacts.

1. Run `make setup`, then `python3 scripts/build_package.py --output build/ghost_ships.zip`.
   The printed SHA-256 is the value for `--package-sha256` below.
2. Make a copy of `configs/config.yaml` called `build/config.yaml`. Set its `data_root` AND
   `runtime_verification_root` to the SAME unique fully qualified URI, for example:
   `hdfs://nyu-dataproc-m/user/YOUR_NYU_SSH_USER/ghost-ships/smoke/UNIQUE_RUN`.
   Keep the other design settings unchanged. No independent local checkpoint override.
3. In your Dataproc home, create a private working directory. Using `gcloud compute scp`,
   upload `requirements-core.lock`, `scripts/prepare_nyu_runtime.sh`,
   `configs/nyu-runtime.lock.json`, `scripts/verify_runtime.py`, `build/config.yaml`, and
   `build/ghost_ships.zip` into it. Each command uses the project/zone/account from your env.
4. SSH to Dataproc, change to that directory, and run `bash prepare_nyu_runtime.sh`.
   Check its SHA-256 output, `pip check` and `environment.freeze.txt`.
5. From that directory submit the resource-capped job:

```bash
PYSPARK_DRIVER_PYTHON="$PWD/environment/bin/python" \
PYSPARK_PYTHON=./environment/bin/python \
spark-submit --master yarn --deploy-mode client \
  --num-executors 1 --executor-cores 1 --executor-memory 1g --driver-memory 1g \
  --conf spark.dynamicAllocation.enabled=false --conf spark.ui.enabled=false \
  --conf spark.yarn.maxAppAttempts=1 \
  --archives environment.tar.gz#environment \
  --files config.yaml,nyu-runtime.lock.json \
  --py-files ghost_ships.zip verify_runtime.py \
  --data-root hdfs://nyu-dataproc-m/user/YOUR_NYU_SSH_USER/ghost-ships/smoke/UNIQUE_RUN \
  --package-sha256 SHA_PRINTED_BY_BUILD_PACKAGE \
  --evidence verification.json
```

The driver reads its submitted local config/lock; executors read distributed copies through
SparkFiles. It validates locked artifacts and imports the complete project
from ZIP on two partitions on **one** YARN container on `nyu-dataproc-w-0`
(not evidence of two worker hosts or concurrent executors). It verifies every
layer/checkpoint URI, writes/reads 100 synthetic rows, and runs a finite
file-source stream that persists real checkpoint metadata under the selected root. It
compares row count and sum, records a JSON report, then stops the query and Spark.

Read back the report, run `yarn application -status APPLICATION_ID`, and list the HDFS
output/checkpoint. A process exit alone is not sufficient. Artifacts are deliberately retained.
This is runtime plumbing evidence, NOT AIS detector validation or a benchmark.

## Execution findings preserved

- Missing `--py-files` correctly failed with ModuleNotFoundError: driver access is not enough.
- Client-mode driver config must use its local submitted paths; executor-only SparkFiles
  paths were not present on the driver and caused a failed attempt, now corrected.
- The authority-less `hdfs:///...` batch path worked, but this NYU file-stream sink failed on
  `_spark_metadata` with "Uri without authority". The selected profile now requires explicit
  `hdfs://nyu-dataproc-m/...` for the entire root, including checkpoints. Failed-run artifacts
  were preserved rather than erased. Unit guards also reject checkpoint traversal/own URIs.

See [runtime evidence](runtime_verification.json) for measured application ID, actual worker
host/interpreter/import paths, dependency versions, source archive hash and stream counts.
The original [cluster smoke](cluster_verification.json) remains dated historical evidence.
Both partition probes in the runtime report used **one** YARN container on
`nyu-dataproc-w-0`; the two `workers` array entries are partition observations,
not distinct hosts or distinct executor containers. This run cannot establish
worker placement across multiple nodes. Separately, a local three-day
`verify_pilot.py` timing measured 21,873,664 rows in 283.37 s wall on Python
3.12.10; see [timing aggregate](pilot_validation_timing_2026-12-12.json).
That local measurement is neither YARN validation speed nor annual capacity.
JupyterHub-to-cluster linkage is not required by this SSH submission profile and is not
claimed verified. Full-year capacity remains GS-13; this work does not approve an annual run.
