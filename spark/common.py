"""Shared configuration and bounded partition replacement for homework 2."""
import argparse
import os
from datetime import date, timedelta
from pyspark.sql import SparkSession, functions as F


def load_date():
    parser = argparse.ArgumentParser()
    parser.add_argument('--load-date', required=True, type=date.fromisoformat)
    return parser.parse_args().load_date


def session(name):
    spark = (SparkSession.builder.appName(name)
        .config('spark.sql.session.timeZone', 'UTC')
        .config('spark.sql.sources.partitionOverwriteMode', 'dynamic')
        .config('spark.sql.shuffle.partitions', '2')
        .config('spark.hadoop.fs.s3a.endpoint', os.getenv('S3_ENDPOINT', 'http://minio:9000'))
        .config('spark.hadoop.fs.s3a.access.key', os.getenv('S3_ACCESS_KEY', 'minioadmin'))
        .config('spark.hadoop.fs.s3a.secret.key', os.getenv('S3_SECRET_KEY', 'minioadmin'))
        .config('spark.hadoop.fs.s3a.path.style.access', 'true')
        .config('spark.hadoop.fs.s3a.connection.ssl.enabled', 'false')
        .config('spark.hadoop.fs.s3a.impl', 'org.apache.hadoop.fs.s3a.S3AFileSystem')
        .config('spark.hadoop.fs.s3a.committer.name', 'file')
        .getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    return spark


def path(layer, table):
    return f"s3a://{os.getenv('S3_BUCKET', 'de-course')}/{layer}/{table}"


def jdbc(spark, query):
    return (spark.read.format('jdbc')
        .option('url', os.getenv('JDBC_URL', 'jdbc:postgresql://postgres:5432/shop'))
        .option('user', os.getenv('PG_USER', 'student'))
        .option('password', os.getenv('PG_PASSWORD', 'studentpass'))
        .option('driver', 'org.postgresql.Driver')
        .option('query', query).load())


def filesystem(spark, uri):
    p = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return p, p.getFileSystem(spark._jsc.hadoopConfiguration())


def sink_has_data(spark, uri):
    p, fs = filesystem(spark, uri)
    if not fs.exists(p):
        return False
    files = fs.listFiles(p, True)
    while files.hasNext():
        item = files.next()
        if (item.getPath().getName().endswith('.parquet') and item.getLen() > 0
                and '/_empty_schema/' not in item.getPath().toString()):
            # A schema-only Parquet file is not evidence of source rows.
            return bool(spark.read.parquet(uri).limit(1).count())
    return False


def sql_window(column, day, pending=False):
    start = day - timedelta(days=3)
    bounded = f"({column} >= DATE '{start}' AND {column} < DATE '{day}')"
    return f'({bounded} OR {column} IS NULL)' if pending else bounded


def window(column, day, pending=False):
    bounded = ((F.col(column) >= F.lit(day - timedelta(days=3))) &
               (F.col(column) < F.lit(day)))
    return (bounded | F.col(column).isNull()) if pending else bounded


def read_window(spark, layer, table, column, day, pending=False):
    from pyspark.errors import AnalysisException
    uri = path(layer, table)
    try:
        df = spark.read.parquet(uri)
    except AnalysisException as exc:
        # Empty partitioned writes contain no data files from which to infer schema.
        marker, fs = filesystem(spark, uri + '/_empty_schema')
        if exc.getErrorClass() != 'UNABLE_TO_INFER_SCHEMA' or not fs.exists(marker):
            raise
        df = spark.read.parquet(uri + '/_empty_schema')
    return df.filter(window(column, day, pending))


def write_window(spark, df, uri, column, day, pending=False, initial=False):
    # Dynamic overwrite preserves all partitions outside the requested window.
    # It cannot remove partitions with zero output rows. Remove only such stale
    # partitions explicitly (also the NULL partition when the last pending clears).
    df = df.persist()
    try:
        present = {r[0] for r in df.select(column).distinct().collect()}
        writer = df.write.mode('overwrite').partitionBy(column)
        if initial:
            writer = writer.option('partitionOverwriteMode', 'static')
        writer.parquet(uri)
        if not initial:
            candidates = {day - timedelta(days=i) for i in range(1, 4)}
            if pending:
                candidates.add(None)
            for value in candidates - present:
                suffix = '__HIVE_DEFAULT_PARTITION__' if value is None else str(value)
                p, fs = filesystem(spark, f'{uri}/{column}={suffix}')
                if fs.exists(p):
                    fs.delete(p, True)
        if not present:
            df.write.mode('overwrite').parquet(uri + '/_empty_schema')
    finally:
        df.unpersist()
