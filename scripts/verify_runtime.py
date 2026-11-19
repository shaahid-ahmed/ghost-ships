#!/usr/bin/env python3
"""GS-01: verify packaged project imports, locked dependencies, root URIs and checkpoints.

Submit on NYU with --py-files ghost_ships.zip, --archives environment.tar.gz#environment,
and --files config.yaml,nyu-runtime.lock.json. Synthetic plumbing only; no AIS findings.
"""
import argparse
import hashlib
import importlib
import json
import os
from pathlib import Path
import pkgutil
import platform
import socket
import sys
import zipfile


def worker_probe(_iterator):
    # These imports intentionally happen in the executor, not just the driver.
    import ghost_ships
    import yaml
    from pyspark import SparkFiles, TaskContext
    from ghost_ships.common.runtime import load_config, resolve_runtime_paths
    config = load_config(SparkFiles.get('config.yaml'))
    lock = json.loads(Path(SparkFiles.get('nyu-runtime.lock.json')).read_text())
    manifest_root = config['runtime_verification_root']
    config['data_root'] = manifest_root
    modules = sorted(info.name for info in pkgutil.walk_packages(
        ghost_ships.__path__, ghost_ships.__name__ + '.'))
    module_paths = {}
    for name in modules:
        module_paths[name] = str(importlib.import_module(name).__file__)
    if not module_paths or not all('.zip/' in path for path in module_paths.values()):
        raise RuntimeError('project modules were not imported from the distributed ZIP')
    if platform.python_version() != lock['python']:
        raise RuntimeError('executor Python differs from runtime lock')
    if yaml.__version__ != lock['application_dependencies']['PyYAML']:
        raise RuntimeError('executor PyYAML differs from application lock')
    archive = Path(SparkFiles.get('ghost_ships.zip'))
    return iter([{'host': socket.gethostname(), 'python': platform.python_version(),
                  'python_executable': sys.executable, 'yaml': yaml.__version__,
                  'yaml_path': str(yaml.__file__), 'modules': module_paths,
                  'paths': resolve_runtime_paths(config),
                  'package_sha256': hashlib.sha256(archive.read_bytes()).hexdigest(),
                  'partition': TaskContext.get().partitionId()}])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-root', required=True,
                        help='unique hdfs://NAMENODE/user/USER/.../smoke/RUN root; never a production lake')
    parser.add_argument('--package-sha256', required=True)
    parser.add_argument('--config', default='config.yaml', help='driver-local submitted config')
    parser.add_argument('--lock', default='nyu-runtime.lock.json', help='driver-local runtime lock')
    parser.add_argument('--evidence', required=True, help='local JSON report on the driver')
    args = parser.parse_args()
    from urllib.parse import urlsplit
    root_uri = urlsplit(args.data_root)
    if (root_uri.scheme != 'hdfs' or not root_uri.netloc
            or not root_uri.path.startswith('/user/') or '/smoke/' not in root_uri.path
            or root_uri.query or root_uri.fragment or '..' in root_uri.path.split('/')):
        parser.error('use a unique fully-qualified hdfs://NAMENODE/user/.../smoke/RUN root')
    from pyspark import SparkFiles
    from ghost_ships.common.runtime import load_config, resolve_runtime_paths
    from ghost_ships.common.spark import get_spark
    import yaml
    import pyspark
    import py4j
    import pyspark.cloudpickle

    spark = get_spark('ghost-ships-gs01-runtime-verification', master='yarn')
    query = None
    try:
        lock_path = Path(args.lock)
        lock = json.loads(lock_path.read_text())
        # The verification config was uploaded separately; scientific thresholds stay unchanged.
        config = load_config(args.config, data_root=args.data_root)
        if config.get('runtime_verification_root') != args.data_root:
            raise RuntimeError('driver and executor verification roots must match')
        paths = resolve_runtime_paths(config)
        actual_versions = {'python': platform.python_version(), 'spark': spark.version,
                           'hadoop': spark._jvm.org.apache.hadoop.util.VersionInfo.getVersion(),
                           'java': spark._jvm.java.lang.System.getProperty('java.version'),
                           'scala': spark._jvm.scala.util.Properties.versionNumberString(),
                           'py4j': py4j.__version__,
                           'pyspark_cloudpickle': pyspark.cloudpickle.__version__}
        for name, value in actual_versions.items():
            if value != lock[name]:
                raise RuntimeError(f'{name} mismatch: actual={value}, locked={lock[name]}')
        if yaml.__version__ != lock['application_dependencies']['PyYAML']:
            raise RuntimeError('driver application dependency mismatch')
        actual_hashes = {}
        for name, expected in lock['provided_artifact_sha256'].items():
            actual = hashlib.sha256(Path(name).read_bytes()).hexdigest()
            if actual != expected:
                raise RuntimeError(f'cluster provided artifact changed: {name}')
            actual_hashes[name] = actual

        workers = spark.sparkContext.parallelize([1, 2], 2).mapPartitions(worker_probe).collect()
        if len(workers) != 2:
            raise RuntimeError('missing executor probe partitions')
        for worker in workers:
            if worker['paths'] != paths or worker['package_sha256'] != args.package_sha256:
                raise RuntimeError('executor config/package differs from driver submission')
            if worker['host'] == socket.gethostname():
                raise RuntimeError('executor probe unexpectedly ran on the master host')

        # Verify every selected URI exists under the SAME root, including checkpoint directories.
        filesystem = spark._jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
        for path in paths.values():
            uri = spark._jvm.org.apache.hadoop.fs.Path(path)
            if filesystem.exists(uri):
                raise RuntimeError('refusing to reuse existing verification path: ' + path)
        for name in ('raw', 'reference', 'gold', 'checkpoints'):
            if not filesystem.mkdirs(spark._jvm.org.apache.hadoop.fs.Path(paths[name])):
                raise RuntimeError('could not create selected URI: ' + paths[name])
        source = paths['bronze'] + '/input'
        sink = paths['silver'] + '/file-stream'
        spark.range(100, numPartitions=2).write.mode('errorifexists').parquet(source)
        batch = spark.read.parquet(source)
        from pyspark.sql import functions as F
        before = batch.agg(F.count('*').alias('rows'), F.sum('id').alias('sum_id')).first()
        query = (spark.readStream.schema(batch.schema).parquet(source).writeStream
                 .format('parquet').option('checkpointLocation', paths['stream_checkpoint'])
                 .outputMode('append').trigger(availableNow=True).start(sink))
        if not query.awaitTermination(120):
            raise RuntimeError('file-stream checkpoint smoke timed out')
        after = spark.read.parquet(sink).agg(F.count('*').alias('rows'),
                                            F.sum('id').alias('sum_id')).first()
        if (before['rows'], before['sum_id']) != (100, sum(range(100))):
            raise AssertionError('batch Parquet roundtrip failed')
        if tuple(before) != tuple(after):
            raise AssertionError('file stream changed the synthetic input')
        checkpoint = spark._jvm.org.apache.hadoop.fs.Path(paths['stream_checkpoint'] + '/metadata')
        if not filesystem.exists(checkpoint):
            raise AssertionError('stream checkpoint metadata not on selected HDFS URI')
        result = {'status': 'passed', 'scope': 'synthetic runtime and packaging verification only',
                  'application_id': spark.sparkContext.applicationId,
                  'spark_master': spark.sparkContext.master, 'driver_host': socket.gethostname(),
                  'versions': actual_versions, 'provided_artifact_sha256': actual_hashes,
                  'application_dependency': {'PyYAML': yaml.__version__},
                  'driver_python': sys.executable, 'workers': workers, 'resolved_paths': paths,
                  'batch_rows': before['rows'], 'stream_rows': after['rows'],
                  'sum_id': after['sum_id'], 'checkpoint_metadata_verified': True,
                  'package_sha256': args.package_sha256,
                  'runtime_lock_sha256': hashlib.sha256(lock_path.read_bytes()).hexdigest()}
        Path(args.evidence).write_text(json.dumps(result, indent=2) + '\n')
        print('GHOST_SHIPS_RUNTIME=' + json.dumps(result, sort_keys=True), flush=True)
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


if __name__ == '__main__':
    main()
