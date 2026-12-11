"""Shared test fixtures: a small synthetic dataset in the original UCI format."""

import os
import random
import sys
from datetime import datetime, timedelta
from pathlib import Path

import time

import pytest

# The containers run in UTC; use the same time zone for the tests.
os.environ["TZ"] = "UTC"
time.tzset()

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark" / "jobs"))
sys.path.insert(0, str(ROOT / "ingest"))

HEADER = ("Date;Time;Global_active_power;Global_reactive_power;Voltage;Global_intensity;"
          "Sub_metering_1;Sub_metering_2;Sub_metering_3")


def make_rows(start: datetime, minutes: int, seed: int = 1) -> list[str]:
    rnd = random.Random(seed)
    rows = []
    for i in range(minutes):
        t = start + timedelta(minutes=i)
        date = f"{t.day}/{t.month}/{t.year}"
        time = t.strftime("%H:%M:%S")
        if i % 97 == 5:  # missing measurement, as in the real data
            rows.append(f"{date};{time};?;?;?;?;?;?;")
            continue
        p = round(rnd.uniform(0.2, 4.0), 3)
        s1, s2 = float(rnd.randint(0, 5)), float(rnd.randint(0, 3))
        s3 = float(rnd.randint(0, 18))
        v = 241.5 if i % 211 != 7 else 300.0  # some implausible voltage readings
        rows.append(f"{date};{time};{p};0.1;{v};{round(p * 4.2, 1)};{s1};{s2};{s3}")
    return rows


@pytest.fixture(scope="session")
def source_file(tmp_path_factory) -> Path:
    """Three days in each of Dec 2006, Jan, Feb and Mar 2007, plus one duplicate row."""
    path = tmp_path_factory.mktemp("source") / "household_power_consumption.txt"
    rows = []
    for k, month_start in enumerate([datetime(2006, 12, 16, 17, 24), datetime(2007, 1, 1),
                                     datetime(2007, 2, 1), datetime(2007, 3, 1)]):
        rows += make_rows(month_start, 3 * 1440, seed=k)
    rows.append(rows[10])  # duplicate timestamp
    path.write_text(HEADER + "\n" + "\n".join(rows) + "\n")
    return path


@pytest.fixture(scope="session")
def spark():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]").appName("tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()
