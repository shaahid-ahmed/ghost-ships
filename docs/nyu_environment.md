# Verified NYU Dataproc environment

SSH and a real Spark-on-YARN/HDFS smoke job verified November 19, 2026 UTC.
Machine-readable evidence: [cluster verification](cluster_verification.json).

| Component | Measured |
|---|---|
| Host | nyu-dataproc-m |
| Project / zone | hpc-dataproc-19b8 / us-central1-f |
| SSH identity | sn4272_nyu_edu |
| Python / Java | 3.11.2 / OpenJDK 11.0.30 |
| Spark / Scala / Hadoop | 3.5.3 / 2.12.18 / 3.3.6 |
| HDFS home | /user/sn4272_nyu_edu |
| HDFS quota snapshot | 500 G space quota, 499.6 G remaining; 300 K namespace entries |
| Cluster node snapshot | 4 RUNNING YARN nodes; shared, not a dedicated team allocation |

## Connect from the Mac

The local ignored `.env.dataproc` contains connection metadata only. No password, OAuth token
or private key belongs in it. Google CLI is installed on the Mac; login uses the NYU account.
Private key stays in `~/.ssh/google_compute_engine`, managed credentials in gcloud's store.

```bash
source .env.dataproc
gcloud compute ssh "$DATAPROC_VM" --project="$GCP_PROJECT" --zone="$GCP_ZONE" --account="$GCP_ACCOUNT"
```

The verified connection automatically used IAP because the master has no external IP, and
uploaded the generated public key through OS Login. No direct public SSH port was opened.
Do not change IAM, firewall rules or cluster configuration to work around a later denial.

## What actually ran

Uploaded `scripts/verify_cluster.py` as `~/ghost-ships-verify-cluster.py`; SHA-256 matched
locally and remotely. Ran:

```bash
spark-submit --master yarn --deploy-mode client \
  --num-executors 1 --executor-cores 1 --executor-memory 1g --driver-memory 1g \
  --conf spark.dynamicAllocation.enabled=false --conf spark.ui.enabled=false \
  --conf spark.yarn.maxAppAttempts=1 \
  "$HOME/ghost-ships-verify-cluster.py" \
  --output hdfs:///user/sn4272_nyu_edu/ghost-ships/smoke/20261119T004949Z
```

The script created 100 synthetic integers in 2 partitions, wrote Parquet to HDFS, read it
back, checked count=100 and sum=4950, and stopped Spark. YARN independently reported
`application_1788279331828_8374` FINISHED / SUCCEEDED. HDFS read-back listed `_SUCCESS` and
two Parquet files (696 and 700 bytes, replication 1). Artifacts are preserved, not cleaned.

For a rerun use a NEW output directory: the writer fails on existing paths. This verifies
Spark/YARN/HDFS execution, not AIS detector correctness, performance or full-year feasibility.
HDFS replication 1 is observed on these files, not asserted for every future lake layer.

## Remaining GS-01 gates

Dependency/connector lock, clean executor imports of the project package and selected-root
URI integration remain unverified. Do not pip-install a different Spark over cluster 3.5.3
or upgrade cluster components. JupyterHub linkage remains unverified. Source AIS has not
been uploaded or processed on the cluster. Full-year storage headroom still needs GS-13.

Public access documentation: https://services.rt.nyu.edu/docs/cloud/dataproc/intro/
