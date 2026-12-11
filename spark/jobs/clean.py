"""Batch job 1: raw CSV deliveries -> cleaned, partitioned Parquet (processed zone).

Usage: spark-submit clean.py --start 2007-01 --end 2007-04
Re-running the job for the same quarter overwrites only that quarter's partitions.
"""

from __future__ import annotations

import sys

from pyspark.sql.types import StringType, StructField, StructType

import common
import transforms

RAW_SCHEMA = StructType([StructField(name, StringType()) for name in [
    "Date", "Time", "Global_active_power", "Global_reactive_power", "Voltage",
    "Global_intensity", "Sub_metering_1", "Sub_metering_2", "Sub_metering_3",
]])


def main() -> int:
    args = common.parse_args(__doc__.splitlines()[0])
    months = transforms.month_range(args.start, args.end)
    quarter = transforms.quarter_label(args.start)
    spark = common.spark_session(f"clean-{quarter}")

    paths = common.existing_paths(spark, [common.partition_path(args.raw_root, m) for m in months])
    if not paths:
        print(f"No raw data for {quarter} ({args.start} to {args.end}); nothing to do.")
        return 0

    raw = (
        spark.read.option("header", True).option("sep", ";").schema(RAW_SCHEMA)
        .csv([f"{p}/*.csv" for p in paths])
    )
    raw_count = raw.count()
    cleaned = transforms.clean(raw).cache()
    summary = transforms.quality_summary(raw_count, cleaned)

    (
        cleaned.repartition("year", "month")
        .write.mode("overwrite")
        .partitionBy("year", "month")
        .parquet(args.processed_root)
    )
    print(f"{quarter}: {summary}")

    if not args.no_db:
        with common.db_cursor() as cur:
            cur.execute(
                """
                INSERT INTO features.batch_runs
                    (quarter, processed_at, raw_rows, clean_rows, rows_with_missing, rows_out_of_range, rows_dropped)
                VALUES (%(quarter)s, now(), %(raw_rows)s, %(clean_rows)s, %(rows_with_missing)s,
                        %(rows_out_of_range)s, %(rows_dropped)s)
                ON CONFLICT (quarter) DO UPDATE SET
                    processed_at = EXCLUDED.processed_at, raw_rows = EXCLUDED.raw_rows,
                    clean_rows = EXCLUDED.clean_rows, rows_with_missing = EXCLUDED.rows_with_missing,
                    rows_out_of_range = EXCLUDED.rows_out_of_range, rows_dropped = EXCLUDED.rows_dropped
                """,
                {"quarter": quarter, **summary},
            )
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
