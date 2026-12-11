"""Tests for the PySpark transformations and the two batch jobs (local Spark)."""

from datetime import datetime

import pytest
from pyspark.sql import functions as F

import transforms


@pytest.fixture(scope="module")
def raw(spark, source_file):
    from clean import RAW_SCHEMA

    return spark.read.option("header", True).option("sep", ";").schema(RAW_SCHEMA).csv(str(source_file))


@pytest.fixture(scope="module")
def cleaned(raw):
    return transforms.clean(raw).cache()


def test_month_helpers():
    assert transforms.month_range("2006-11", "2007-02") == ["2006-11", "2006-12", "2007-01"]
    assert transforms.quarter_label("2007-04") == "2007-Q2"
    assert transforms.quarter_label("2006-10") == "2006-Q4"


def test_clean_parses_types_and_removes_duplicates(raw, cleaned):
    assert raw.count() == 4 * 3 * 1440 + 1
    assert cleaned.count() == 4 * 3 * 1440  # duplicate removed
    first = cleaned.orderBy("ts").first()
    assert first["ts"] == datetime(2006, 12, 16, 17, 24)
    assert isinstance(first["active_power_kw"], float)


def test_clean_flags_missing_and_out_of_range(cleaned):
    missing = cleaned.where(~F.col("is_complete")).count()
    out_of_range = cleaned.where(~F.col("is_in_range")).count()
    assert missing > 0 and out_of_range > 0
    # '?' became null, not zero
    assert cleaned.where(~F.col("is_complete")).where(F.col("voltage_v").isNotNull()).count() == 0


def test_other_energy_is_derived(cleaned):
    row = cleaned.where(F.col("is_complete")).first()
    expected = row["active_power_kw"] * 1000 / 60 - row["kitchen_wh"] - row["laundry_wh"] - row["heating_cooling_wh"]
    assert row["other_wh"] == pytest.approx(expected)


def test_hourly_features(cleaned):
    hourly = transforms.hourly_features(cleaned, "2007-Q1")
    jan = hourly.where(F.col("hour_start") == datetime(2007, 1, 1, 10)).first()
    assert 0 < jan["minutes_measured"] <= 60
    assert jan["completeness"] == pytest.approx(jan["minutes_measured"] / 60)
    assert jan["min_active_power_kw"] <= jan["avg_active_power_kw"] <= jan["max_active_power_kw"]
    assert jan["quarter"] == "2007-Q1"


def test_daily_features(cleaned):
    daily = transforms.daily_features(cleaned, "2007-Q1")
    day = daily.where(F.col("day") == datetime(2007, 1, 1).date()).first()
    assert day["day_of_week"] == 1 and day["is_weekend"] is False  # 1 Jan 2007 was a Monday
    assert 0 <= day["peak_hour"] <= 23
    assert 0.9 < day["completeness"] <= 1.0


def test_quality_summary(raw, cleaned):
    summary = transforms.quality_summary(raw.count(), cleaned)
    assert summary["rows_dropped"] == 1
    assert summary["clean_rows"] == 4 * 3 * 1440
