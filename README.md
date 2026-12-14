# Batch-processing data architecture for a quarterly ML application

Portfolio project for **Data Engineering (DLMDSEDE02)**, IU International University of Applied Sciences
Author: Rohan Somashekhar Ankad

This repository builds a complete, reproducible batch data backend with one command. It ingests about
2 million time-stamped smart-meter measurements month by month into an HDFS data lake, cleans and
aggregates them every quarter with Apache Spark, and delivers hourly and daily features to a PostgreSQL
database that a machine learning application (not part of this project) reads for its quarterly retraining.

![Architecture](docs/architecture.png)

## Contents

- [Quick start](#quick-start)
- [What happens after the start](#what-happens-after-the-start)
- [Checking the results](#checking-the-results)
- [Components and Docker images](#components-and-docker-images)
- [Data](#data)
- [Reliability, scalability, maintainability](#reliability-scalability-maintainability)
- [Security, governance and data protection](#security-governance-and-data-protection)
- [Repository structure](#repository-structure)
- [Tests](#tests)
- [Troubleshooting](#troubleshooting)

## Quick start

**Requirements:** Docker Desktop (Windows, macOS) or Docker Engine with Compose v2 (Linux), with at least
**8 GB of memory** and 4 CPUs assigned to Docker, about 10 GB of free disk space and an internet connection
for the first start.

```bash
git clone https://github.com/RohanSAnkad/power-batch-pipeline.git
cd power-batch-pipeline
cp .env.example .env          # Windows PowerShell: copy .env.example .env
# open .env and replace every "change-me" value with your own passwords
docker compose up -d --build
```

The first start downloads the images and the dataset and takes about 10 to 15 minutes. Then open:

| What | URL | Login |
|---|---|---|
| Airflow (pipelines) | http://localhost:8080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` from `.env` |
| Spark master | http://localhost:8081 | – |
| HDFS namenode | http://localhost:9870 | – |
| Feature database | `localhost:5433`, database `features` | user `ml_reader`, `ML_READER_PASSWORD` |

Stop with `docker compose down` (the data stays in Docker volumes) or remove everything with
`docker compose down -v`.

## What happens after the start

1. **hdfs-init** creates `/datalake/raw` and `/datalake/processed` in HDFS and gives them to the
   `pipeline` user only.
2. The **ingest** service downloads the dataset from the UCI repository and splits it into 48 monthly
   delivery files (December 2006 to November 2010). This simulates a smart-meter operator that sends one
   file per month.
3. The DAG **`ingest_monthly`** runs once per month. Because `catchup=True`, Airflow replays all 48 months
   one after another. Each run calls `POST /ingest?month=YYYY-MM`. The service checks the header, the
   number of fields and the month of every row, computes a SHA-256 checksum and writes the file with a
   JSON manifest to `/datalake/raw/household_power/year=YYYY/month=MM/`. The partition is written to a
   temporary folder first and then renamed, so Spark never sees half a file.
4. The DAG **`process_quarterly`** runs once per quarter (17 quarters from Q4 2006 to Q4 2010):
   - `wait_for_monthly_deliveries` waits until the three months of the quarter are in HDFS,
   - `spark_clean` parses timestamps, turns `?` into missing values, removes duplicates, flags implausible
     readings and writes Parquet partitioned by year and month,
   - `spark_aggregate` computes hourly and daily features and loads them into PostgreSQL,
   - `check_features` is a data quality gate that fails the run if too many rows were lost.

Processing all four years takes roughly 30 to 60 minutes on a laptop.

## Checking the results

```bash
bash scripts/check_results.sh
```

or query the database directly as the ML application would:

```bash
docker compose exec serving-db psql -U ml_reader -d features \
  -c "SELECT day, energy_kwh, energy_kwh_lag_1d, peak_hour FROM features.v_daily_training ORDER BY day LIMIT 10;"
```

| Table / view | Content |
|---|---|
| `features.power_hourly` | one row per hour: mean, min and max load, energy, sub-meters, completeness |
| `features.power_daily` | one row per day: energy, peak hour, weekday and weekend flag, completeness |
| `features.v_daily_training` | daily features plus lag features, only days that are at least 90 % complete |
| `features.batch_runs` | one row per quarter: raw, clean, missing and implausible rows (data quality log) |

## Components and Docker images

| Task | Service | Image | Modified? |
|---|---|---|---|
| Ingestion | `ingest` | `apache/hadoop:3.4.1` | yes: adds the Python ingestion service (standard library only) |
| Storage | `namenode`, `datanode`, `hdfs-init` | `apache/hadoop:3.4.1` | yes: data folder owned by the hadoop user so volumes persist |
| Processing | `spark-master`, `spark-worker` | `spark:3.5.7-scala2.12-java17-python3-ubuntu` (official) | no |
| Orchestration | `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor`, `airflow-init` | `apache/airflow:3.3.2-python3.10` | yes: adds Java 17, the Spark client and the PostgreSQL JDBC driver |
| Delivery | `serving-db` | `postgres:16` | no, configured by `postgres/init/01-init.sh` |
| Airflow metadata | `airflow-db` | `postgres:16` | no |

Why these choices:

- **HDFS** is the storage layer of the Hadoop ecosystem and Spark reads and writes it natively. The
  popular MinIO object store was not used because its community edition stopped publishing Docker images
  in 2025, and Bitnami images were avoided for the same reason.
- **Spark** processes the data in parallel and the same jobs scale from one laptop to a cluster.
- **Airflow** schedules the monthly and quarterly runs, retries failed tasks and keeps a log of every
  run. Tasks submit the Spark jobs in client mode, so the Airflow image contains the Spark client with the
  same Python version (3.10) as the Spark workers.
- **PostgreSQL** gives the ML application a simple SQL interface with access control.

## Data

[Individual Household Electric Power Consumption](https://archive.ics.uci.edu/dataset/235/individual+household+electric+power+consumption),
UCI Machine Learning Repository, Hebrail and Berard (2012), licensed under CC BY 4.0.
2,075,259 measurements, one per minute, from a house near Paris, December 2006 to November 2010, with
about 1.25 % missing values. If the download fails, place `household_power_consumption.txt` manually
into the `ingest-data` volume under `source/` (see Troubleshooting).

## Reliability, scalability, maintainability

**Reliability**
- every long-running service has a health check and `restart: unless-stopped`, and services start only
  when the services they depend on are healthy
- Airflow retries failed tasks, and a sensor waits for missing deliveries instead of failing
- all steps are idempotent: re-ingesting a month replaces its partition (and is skipped if the checksum is
  unchanged), the clean job overwrites only its own partitions, and the aggregate job deletes and reloads
  its quarter
- the raw zone keeps the original files with checksums, so every result can be rebuilt

**Scalability**
- more Spark workers: `docker compose up -d --scale spark-worker=3`
- data is partitioned by year and month, so a quarterly job reads only three partitions
- HDFS can grow by adding datanodes (with `dfs.replication` raised accordingly)
- the same jobs run unchanged on a larger cluster, only the master URL changes

**Maintainability**
- the whole infrastructure is code in `docker-compose.yml`, one container per responsibility
- image versions are pinned, all settings are in `.env`
- transformation logic is in one module (`spark/jobs/transforms.py`) with unit tests
- GitHub Actions runs the tests, builds the images and runs the whole pipeline on every push

## Security, governance and data protection

- all containers share a private Docker network; only the web UIs and the feature database are published,
  and only on `127.0.0.1`, so they are not reachable from other machines
- passwords are kept in `.env`, which is excluded from Git; `.env.example` contains placeholders only
- least privilege in PostgreSQL: `etl_writer` owns the feature schema, `ml_reader` can only read
- HDFS permissions are enabled: `/datalake` belongs to the `pipeline` user with mode 750
- lineage and auditability: a manifest with source, licence, row counts and checksum for every delivery,
  the `batch_runs` quality table for every quarter, and the Airflow log of every task
- the dataset contains no personal data; for real smart-meter data, the customer identifiers would have to
  be pseudonymised in the ingestion service before they reach the data lake (GDPR)

Limits of this local setup: HDFS uses simple authentication (Kerberos would be needed in production),
connections inside the Docker network are not encrypted, and the Airflow Fernet key is optional.

## Repository structure

```
docker-compose.yml          the complete infrastructure
.env.example                configuration template (copy to .env)
airflow/Dockerfile          Airflow + Java + Spark client
airflow/dags/               ingest_monthly.py, process_quarterly.py
spark/jobs/                 clean.py, aggregate.py, transforms.py, common.py
ingest/                     ingestion microservice and its Dockerfile
hdfs/                       HDFS image and configuration
postgres/init/              roles, tables and view of the feature database
scripts/                    result check and CI helper
tests/                      unit and integration tests
docs/architecture.png       architecture diagram
```

## Tests

```bash
pip install -r requirements-dev.txt     # needs Java 17
pytest
```

The tests run the transformations and both Spark jobs on a local Spark session and test the ingestion
service with HDFS replaced by a small stub (`tests/fake_hdfs.py`).

## Troubleshooting

| Problem | Solution |
|---|---|
| containers stop or restart again and again | give Docker more memory (Settings → Resources, at least 8 GB) |
| port 8080, 8081, 9870 or 5433 already in use | change the left port number in `docker-compose.yml`, e.g. `127.0.0.1:8090:8080` |
| `ingest` stays unhealthy | `docker compose logs ingest`; if the download failed, copy the file in: `docker compose cp household_power_consumption.txt ingest:/data/source/` and `docker compose restart ingest` |
| Airflow shows no DAGs | wait one minute, then `docker compose logs airflow-dag-processor` |
| start completely from scratch | `docker compose down -v` and `docker compose up -d --build` |


## Results of a complete run

Run on a MacBook Air M3 (8 GB RAM, Docker Desktop, `SPARK_WORKER_MEMORY=1g`):

| Check | Result |
|---|---|
| Monthly ingest runs | 48 of 48 successful |
| Quarterly processing runs | 17 of 17 successful (about 25 s per quarter) |
| Raw rows in HDFS | 2,075,259 (131 MB) |
| Rows with missing values removed | 25,979 (1.25 %) |
| Out-of-range values / duplicates | 0 / 0 |
| Processed Parquet in HDFS | 33 MB, partitioned by year/month |
| Feature rows in PostgreSQL | 34,168 hourly, 1,433 daily (2006-12-16 to 2010-11-26) |
| CI (GitHub Actions) | tests, image build and end-to-end run successful |

![Airflow ingest_monthly](docs/results/airflow_ingest_monthly.png)
![Airflow process_quarterly](docs/results/airflow_process_quarterly.png)
![Spark UI](docs/results/spark_ui.png)
![HDFS listing](docs/results/hdfs_listing.png)
![HDFS access denied for anonymous user](docs/results/hdfs_access_denied.png)
![check_results.sh output](docs/results/check_results.png)
![GitHub Actions](docs/results/github_actions.png)
