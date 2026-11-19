#!/usr/bin/env python3
"""Tiny YARN/HDFS verification, not an AIS analysis or scale benchmark.

Run with spark-submit --master yarn --deploy-mode client --num-executors 1
--executor-cores 1 --executor-memory 1g --driver-memory 1g
--conf spark.dynamicAllocation.enabled=false scripts/verify_cluster.py
--output hdfs:///user/YOUR_USER/ghost-ships/smoke/UNIQUE_RUN

Preserves the tiny Parquet output as execution evidence. Existing paths fail rather than
being overwritten. Submit only inside the user's approved course resource allocation.
"""
import argparse
import json


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    if not args.output.startswith('hdfs:///user/'):
        parser.error('output must be an explicit hdfs:///user/... path')
    from pyspark.sql import SparkSession, functions as F
    spark = SparkSession.builder.appName('ghost-ships-environment-verification').getOrCreate()
    try:
        if spark.sparkContext.master != 'yarn':
            raise RuntimeError('Cluster verification requires master=yarn, not local Spark')
        source = spark.range(0, 100, 1, numPartitions=2)
        source.write.mode('errorifexists').parquet(args.output)
        restored = spark.read.parquet(args.output)
        aggregate = restored.agg(F.count('*').alias('rows'), F.sum('id').alias('sum_id')).first()
        expected_sum = sum(range(100))
        if aggregate['rows'] != 100 or aggregate['sum_id'] != expected_sum:
            raise AssertionError('Parquet round trip changed count or sum')
        print('GHOST_SHIPS_VERIFICATION=' + json.dumps({
            'status': 'passed', 'master': spark.sparkContext.master,
            'application_id': spark.sparkContext.applicationId,
            'spark_version': spark.version, 'output': args.output,
            'input_partitions': source.rdd.getNumPartitions(),
            'rows': aggregate['rows'], 'sum_id': aggregate['sum_id'],
            'scope': '100 synthetic integers; not AIS data or a performance benchmark',
        }, sort_keys=True), flush=True)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
