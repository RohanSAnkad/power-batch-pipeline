"""Pure PySpark transformations shared by the batch jobs (and the unit tests)."""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

NUMERIC_COLUMNS = {
    "Global_active_power": "active_power_kw",
    "Global_reactive_power": "reactive_power_kw",
    "Voltage": "voltage_v",
    "Global_intensity": "intensity_a",
    "Sub_metering_1": "kitchen_wh",
    "Sub_metering_2": "laundry_wh",
    "Sub_metering_3": "heating_cooling_wh",
}
# Plausibility limits for a European household connection (data quality rules)
RANGES = {
    "active_power_kw": (0.0, 15.0),
    "reactive_power_kw": (0.0, 5.0),
    "voltage_v": (200.0, 260.0),
    "intensity_a": (0.0, 60.0),
}


def month_range(start: str, end: str) -> list[str]:
    """Months in the half-open interval [start, end), e.g. ('2007-01', '2007-04')."""
    y, m = map(int, start.split("-"))
    end_y, end_m = map(int, end.split("-"))
    months = []
    while (y, m) < (end_y, end_m):
        months.append(f"{y:04d}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return months


def quarter_label(start: str) -> str:
    y, m = map(int, start.split("-"))
    return f"{y}-Q{(m - 1) // 3 + 1}"


def clean(raw: DataFrame) -> DataFrame:
    """Typed, validated and de-duplicated minute records.

    * builds a timestamp from Date + Time and drops rows without a valid one
    * converts '?' and empty strings to null and casts measurements to double
    * removes duplicate timestamps
    * flags incomplete and implausible rows instead of silently deleting them
    * derives energy not covered by the three sub-meters
    """
    df = raw.select(
        F.to_timestamp(F.concat_ws(" ", F.col("Date"), F.col("Time")), "d/M/yyyy H:mm:ss").alias("ts"),
        *[
            F.when(F.trim(F.col(src)).isin("?", ""), None)
            .otherwise(F.col(src))
            .cast("double")
            .alias(dst)
            for src, dst in NUMERIC_COLUMNS.items()
        ],
    ).where(F.col("ts").isNotNull())

    df = df.dropDuplicates(["ts"])

    complete = F.lit(True)
    for col in NUMERIC_COLUMNS.values():
        complete = complete & F.col(col).isNotNull()
    in_range = F.lit(True)
    for col, (low, high) in RANGES.items():
        in_range = in_range & (F.col(col).isNull() | F.col(col).between(low, high))

    return (
        df.withColumn("is_complete", complete)
        .withColumn("is_in_range", in_range)
        # active power (kW) for one minute -> Wh, minus the three sub-meters
        .withColumn(
            "other_wh",
            F.col("active_power_kw") * 1000 / 60
            - F.col("kitchen_wh") - F.col("laundry_wh") - F.col("heating_cooling_wh"),
        )
        .withColumn("year", F.year("ts"))
        .withColumn("month", F.month("ts"))
    )


def _usable(df: DataFrame) -> DataFrame:
    return df.where(F.col("is_complete") & F.col("is_in_range"))


def hourly_features(clean_df: DataFrame, quarter: str) -> DataFrame:
    return (
        _usable(clean_df)
        .groupBy(F.date_trunc("hour", "ts").alias("hour_start"))
        .agg(
            F.count("*").cast("int").alias("minutes_measured"),
            F.avg("active_power_kw").alias("avg_active_power_kw"),
            F.max("active_power_kw").alias("max_active_power_kw"),
            F.min("active_power_kw").alias("min_active_power_kw"),
            F.avg("reactive_power_kw").alias("avg_reactive_power_kw"),
            F.avg("voltage_v").alias("avg_voltage_v"),
            F.avg("intensity_a").alias("avg_intensity_a"),
            (F.sum("active_power_kw") / 60).alias("energy_kwh"),
            F.sum("kitchen_wh").alias("kitchen_wh"),
            F.sum("laundry_wh").alias("laundry_wh"),
            F.sum("heating_cooling_wh").alias("heating_cooling_wh"),
            F.sum("other_wh").alias("other_wh"),
        )
        .withColumn("completeness", F.col("minutes_measured") / 60.0)
        .withColumn("quarter", F.lit(quarter))
    )


def daily_features(clean_df: DataFrame, quarter: str) -> DataFrame:
    usable = _usable(clean_df).withColumn("day", F.to_date("ts"))
    per_hour = usable.groupBy("day", F.hour("ts").alias("hour")).agg(F.sum("active_power_kw").alias("load"))
    peak = (
        per_hour.withColumn("rank", F.row_number().over(Window.partitionBy("day").orderBy(F.desc("load"))))
        .where(F.col("rank") == 1)
        .select("day", F.col("hour").alias("peak_hour"))
    )
    daily = usable.groupBy("day").agg(
        F.count("*").cast("int").alias("minutes_measured"),
        F.avg("active_power_kw").alias("avg_active_power_kw"),
        F.max("active_power_kw").alias("max_active_power_kw"),
        (F.sum("active_power_kw") / 60).alias("energy_kwh"),
        F.sum("kitchen_wh").alias("kitchen_wh"),
        F.sum("laundry_wh").alias("laundry_wh"),
        F.sum("heating_cooling_wh").alias("heating_cooling_wh"),
        F.sum("other_wh").alias("other_wh"),
    )
    # Spark: dayofweek 1 = Sunday ... 7 = Saturday  ->  ISO 1 = Monday ... 7 = Sunday
    iso_dow = ((F.dayofweek("day") + 5) % 7) + 1
    return (
        daily.join(peak, "day", "left")
        .withColumn("completeness", F.col("minutes_measured") / 1440.0)
        .withColumn("day_of_week", iso_dow.cast("int"))
        .withColumn("is_weekend", iso_dow >= 6)
        .withColumn("quarter", F.lit(quarter))
    )


def quality_summary(raw_count: int, clean_df: DataFrame) -> dict:
    row = clean_df.agg(
        F.count("*").alias("clean_rows"),
        F.sum(F.when(~F.col("is_complete"), 1).otherwise(0)).alias("rows_with_missing"),
        F.sum(F.when(~F.col("is_in_range"), 1).otherwise(0)).alias("rows_out_of_range"),
    ).first()
    clean_rows = int(row["clean_rows"] or 0)
    return {
        "raw_rows": raw_count,
        "clean_rows": clean_rows,
        "rows_with_missing": int(row["rows_with_missing"] or 0),
        "rows_out_of_range": int(row["rows_out_of_range"] or 0),
        "rows_dropped": raw_count - clean_rows,
    }


def first_day(month: str) -> date:
    y, m = map(int, month.split("-"))
    return date(y, m, 1)
