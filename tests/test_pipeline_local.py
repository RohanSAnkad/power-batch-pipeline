"""End-to-end run of ingestion -> clean -> aggregate on the local file system.

HDFS is replaced by a local folder and the database writes are skipped (--no-db);
everything else runs exactly as in the containers.
"""

import importlib
import sys

import pytest
from pyspark.sql import functions as F

from test_ingest import FAKE_HDFS


def test_quarter_end_to_end(tmp_path, source_file, spark, monkeypatch, capsys):
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("FAKE_HDFS_ROOT", str(tmp_path / "hdfs"))
    monkeypatch.setenv("HDFS_CMD", str(FAKE_HDFS))
    (tmp_path / "data" / "source").mkdir(parents=True)
    (tmp_path / "data" / "source" / "household_power_consumption.txt").write_text(source_file.read_text())
    import ingest_service

    svc = importlib.reload(ingest_service)
    svc.split_into_monthly_files()
    for month in ["2007-01", "2007-02", "2007-03"]:
        assert svc.ingest_month(month)["status"] == "ingested"

    raw_root = f"file://{tmp_path}/hdfs/datalake/raw/household_power"
    processed_root = f"file://{tmp_path}/hdfs/datalake/processed/household_power"
    args = ["--start", "2007-01", "--end", "2007-04", "--raw-root", raw_root,
            "--processed-root", processed_root, "--no-db"]

    import aggregate
    import clean

    for job in (clean, aggregate):
        monkeypatch.setattr(sys, "argv", [job.__name__ + ".py", *args])
        monkeypatch.setattr(spark, "stop", lambda: None)  # keep the shared test session
        assert job.main() == 0

    out = capsys.readouterr().out
    assert "2007-Q1: " in out and " hourly rows, " in out
    hourly = int(out.split("2007-Q1: ")[-1].split(" hourly rows")[0])
    assert hourly == 3 * 3 * 24  # three days in each of the three months

    processed = spark.read.parquet(processed_root)
    assert processed.select("year", "month").distinct().count() == 3
    assert processed.agg(F.min("ts")).first()[0].month == 1

    # running the clean job again overwrites the partitions instead of duplicating rows
    before = processed.count()
    monkeypatch.setattr(sys, "argv", ["clean.py", *args])
    clean.main()
    assert spark.read.parquet(processed_root).count() == before
