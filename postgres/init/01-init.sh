#!/bin/bash
# Runs once, when the serving database volume is created for the first time.
# Creates least-privilege roles, the feature schema, tables and the training view.
# No "set -euo pipefail": the postgres entrypoint may source this file. Errors
# still stop the script through psql ON_ERROR_STOP.

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -v etl_pw="$ETL_WRITER_PASSWORD" -v ml_pw="$ML_READER_PASSWORD" <<'EOSQL'
-- Roles: the ETL jobs write, the ML application only reads
CREATE ROLE etl_writer LOGIN PASSWORD :'etl_pw';
CREATE ROLE ml_reader  LOGIN PASSWORD :'ml_pw';

REVOKE ALL ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA features AUTHORIZATION etl_writer;
GRANT USAGE ON SCHEMA features TO ml_reader;

SET ROLE etl_writer;

CREATE TABLE features.power_hourly (
    hour_start              TIMESTAMP PRIMARY KEY,
    minutes_measured        INTEGER NOT NULL,
    completeness            DOUBLE PRECISION NOT NULL,
    avg_active_power_kw     DOUBLE PRECISION,
    max_active_power_kw     DOUBLE PRECISION,
    min_active_power_kw     DOUBLE PRECISION,
    avg_reactive_power_kw   DOUBLE PRECISION,
    avg_voltage_v           DOUBLE PRECISION,
    avg_intensity_a         DOUBLE PRECISION,
    energy_kwh              DOUBLE PRECISION,
    kitchen_wh              DOUBLE PRECISION,
    laundry_wh              DOUBLE PRECISION,
    heating_cooling_wh      DOUBLE PRECISION,
    other_wh                DOUBLE PRECISION,
    quarter                 TEXT NOT NULL
);

CREATE TABLE features.power_daily (
    day                     DATE PRIMARY KEY,
    minutes_measured        INTEGER NOT NULL,
    completeness            DOUBLE PRECISION NOT NULL,
    avg_active_power_kw     DOUBLE PRECISION,
    max_active_power_kw     DOUBLE PRECISION,
    energy_kwh              DOUBLE PRECISION,
    peak_hour               INTEGER,
    kitchen_wh              DOUBLE PRECISION,
    laundry_wh              DOUBLE PRECISION,
    heating_cooling_wh      DOUBLE PRECISION,
    other_wh                DOUBLE PRECISION,
    day_of_week             INTEGER NOT NULL,
    is_weekend              BOOLEAN NOT NULL,
    quarter                 TEXT NOT NULL
);

-- One row per processed quarter: governance and monitoring
CREATE TABLE features.batch_runs (
    quarter                 TEXT PRIMARY KEY,
    processed_at            TIMESTAMP NOT NULL DEFAULT now(),
    raw_rows                BIGINT,
    clean_rows              BIGINT,
    rows_with_missing       BIGINT,
    rows_out_of_range       BIGINT,
    rows_dropped            BIGINT,
    hourly_rows             BIGINT,
    daily_rows              BIGINT
);

-- Ready-to-use training set for the ML application (daily load forecasting)
CREATE VIEW features.v_daily_training AS
SELECT d.*,
       LAG(energy_kwh, 1) OVER w AS energy_kwh_lag_1d,
       LAG(energy_kwh, 7) OVER w AS energy_kwh_lag_7d,
       AVG(energy_kwh) OVER (ORDER BY day ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING) AS energy_kwh_avg_prev_7d
FROM features.power_daily d
WHERE completeness >= 0.9
WINDOW w AS (ORDER BY day);

RESET ROLE;
GRANT SELECT ON ALL TABLES IN SCHEMA features TO ml_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE etl_writer IN SCHEMA features GRANT SELECT ON TABLES TO ml_reader;
EOSQL

echo "Serving database initialised: schema 'features', roles etl_writer and ml_reader."
