"""Batch job 2: cleaned Parquet -> hourly and daily features in PostgreSQL.

Usage: spark-submit aggregate.py --start 2007-01 --end 2007-04
The job first deletes the quarter's rows and then appends them again, so running it
twice gives the same result (idempotent load).
"""

from __future__ import annotations

import sys

from pyspark.sql import functions as F

import common
import transforms

HOURLY_COLUMNS = [
    "hour_start", "minutes_measured", "completeness", "avg_active_power_kw", "max_active_power_kw",
    "min_active_power_kw", "avg_reactive_power_kw", "avg_voltage_v", "avg_intensity_a", "energy_kwh",
    "kitchen_wh", "laundry_wh", "heating_cooling_wh", "other_wh", "quarter",
]
DAILY_COLUMNS = [
    "day", "minutes_measured", "completeness", "avg_active_power_kw", "max_active_power_kw", "energy_kwh",
    "peak_hour", "kitchen_wh", "laundry_wh", "heating_cooling_wh", "other_wh", "day_of_week",
    "is_weekend", "quarter",
]


def main() -> int:
    args = common.parse_args(__doc__.splitlines()[0])
    quarter = transforms.quarter_label(args.start)
    start, end = transforms.first_day(args.start), transforms.first_day(args.end)
    spark = common.spark_session(f"aggregate-{quarter}")

    if not common.existing_paths(spark, [args.processed_root]):
        print(f"No processed data yet; nothing to do for {quarter}.")
        return 0

    # Spark writes the partitions as year=2007/month=7 (integers). Filtering on the
    # partition columns lets Spark read only the three months of this quarter.
    months = [int(m.replace("-", "")) for m in transforms.month_range(args.start, args.end)]
    cleaned = (
        spark.read.parquet(args.processed_root)
        .where((F.col("year") * 100 + F.col("month")).isin(months))
        .where((F.col("ts") >= F.lit(start)) & (F.col("ts") < F.lit(end)))
    )
    hourly = transforms.hourly_features(cleaned, quarter).select(*HOURLY_COLUMNS).cache()
    daily = transforms.daily_features(cleaned, quarter).select(*DAILY_COLUMNS).cache()
    n_hourly, n_daily = hourly.count(), daily.count()
    print(f"{quarter}: {n_hourly} hourly rows, {n_daily} daily rows")

    if not args.no_db:
        with common.db_cursor() as cur:
            cur.execute("DELETE FROM features.power_hourly WHERE quarter = %s", (quarter,))
            cur.execute("DELETE FROM features.power_daily WHERE quarter = %s", (quarter,))
        url, props = common.jdbc_url(), common.jdbc_properties()
        hourly.write.jdbc(url, "features.power_hourly", mode="append", properties=props)
        daily.write.jdbc(url, "features.power_daily", mode="append", properties=props)
        with common.db_cursor() as cur:
            cur.execute(
                "UPDATE features.batch_runs SET hourly_rows = %s, daily_rows = %s WHERE quarter = %s",
                (n_hourly, n_daily, quarter),
            )
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
