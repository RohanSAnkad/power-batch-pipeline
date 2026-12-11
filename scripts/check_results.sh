#!/usr/bin/env bash
# Shows what the pipeline has produced so far.
# Usage: bash scripts/check_results.sh
set -euo pipefail
cd "$(dirname "$0")/.."

echo "== Containers"
docker compose ps --format "table {{.Service}}\t{{.State}}\t{{.Health}}"

echo; echo "== Raw zone in HDFS (one partition per ingested month)"
docker compose exec -T -e HADOOP_USER_NAME=pipeline namenode \
  hdfs dfs -count /datalake/raw/household_power /datalake/processed/household_power || true

echo; echo "== Processed quarters (features.batch_runs)"
docker compose exec -T serving-db psql -U postgres -d "${SERVING_DB:-features}" -c \
  "SELECT quarter, raw_rows, clean_rows, rows_with_missing, rows_out_of_range, hourly_rows, daily_rows
     FROM features.batch_runs ORDER BY quarter;"

echo "== Feature tables"
docker compose exec -T serving-db psql -U postgres -d "${SERVING_DB:-features}" -c \
  "SELECT (SELECT count(*) FROM features.power_hourly) AS hourly_rows,
          (SELECT count(*) FROM features.power_daily)  AS daily_rows,
          (SELECT min(day) FROM features.power_daily)  AS first_day,
          (SELECT max(day) FROM features.power_daily)  AS last_day;"
