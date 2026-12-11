"""Helpers shared by the Spark jobs: arguments, Spark session, HDFS paths, database."""

from __future__ import annotations

import argparse
import os
from contextlib import contextmanager

from pyspark.sql import SparkSession

RAW_ROOT = os.environ.get("RAW_ROOT", "hdfs://namenode:8020/datalake/raw/household_power")
PROCESSED_ROOT = os.environ.get("PROCESSED_ROOT", "hdfs://namenode:8020/datalake/processed/household_power")


def parse_args(description: str) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--start", required=True, help="first month, YYYY-MM (inclusive)")
    parser.add_argument("--end", required=True, help="end month, YYYY-MM (exclusive)")
    parser.add_argument("--raw-root", default=RAW_ROOT)
    parser.add_argument("--processed-root", default=PROCESSED_ROOT)
    parser.add_argument("--no-db", action="store_true", help="skip database writes (tests)")
    return parser.parse_args()


def spark_session(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # one quarter is ~130,000 rows: a few partitions are enough
        .config("spark.sql.shuffle.partitions", "16")
        # one datanode on a laptop: keep one copy of each block
        .config("spark.hadoop.dfs.replication", os.environ.get("HDFS_REPLICATION", "1"))
        .getOrCreate()
    )


def partition_path(root: str, month: str) -> str:
    year, mon = month.split("-")
    return f"{root}/year={year}/month={mon}"


def existing_paths(spark: SparkSession, paths: list[str]) -> list[str]:
    """Keep only paths that exist (months outside the dataset are skipped)."""
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    found = []
    for path in paths:
        hpath = jvm.org.apache.hadoop.fs.Path(path)
        if hpath.getFileSystem(conf).exists(hpath):
            found.append(path)
    return found


# ------------------------------------------------------------------ database
def jdbc_url() -> str:
    host = os.environ.get("SERVING_DB_HOST", "serving-db")
    port = os.environ.get("SERVING_DB_PORT", "5432")
    db = os.environ.get("SERVING_DB", "features")
    return f"jdbc:postgresql://{host}:{port}/{db}"


def jdbc_properties() -> dict:
    return {
        "user": "etl_writer",
        "password": os.environ["ETL_WRITER_PASSWORD"],
        "driver": "org.postgresql.Driver",
    }


@contextmanager
def db_cursor():
    """Short-lived connection for deletes and bookkeeping (runs in the Spark driver)."""
    try:
        import psycopg2 as driver
    except ImportError:  # newer Airflow images ship psycopg 3
        import psycopg as driver
    conn = driver.connect(
        host=os.environ.get("SERVING_DB_HOST", "serving-db"),
        port=int(os.environ.get("SERVING_DB_PORT", "5432")),
        dbname=os.environ.get("SERVING_DB", "features"),
        user="etl_writer",
        password=os.environ["ETL_WRITER_PASSWORD"],
    )
    try:
        with conn.cursor() as cur:
            yield cur
        conn.commit()
    finally:
        conn.close()
