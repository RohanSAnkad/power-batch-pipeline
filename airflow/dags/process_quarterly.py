"""DAG B - quarterly processing for the ML application.

Once per quarter (January, April, July, October):
  1. wait until all three months of the finished quarter are in the raw zone
  2. Spark job "clean": raw CSV -> validated Parquet in the processed zone
  3. Spark job "aggregate": Parquet -> hourly and daily features in PostgreSQL
  4. check that the features arrived (data quality gate)
"""

from __future__ import annotations

import json
import os
import urllib.request
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

INGEST_URL = os.environ.get("INGEST_URL", "http://ingest:8000")
JOBS = "/opt/airflow/spark_jobs"
# spark-submit runs in client mode inside the Airflow container; the executors on
# the Spark workers connect back to the driver through the fixed ports below.
def spark_submit(job: str) -> str:
    return " ".join([
        "spark-submit --master spark://spark-master:7077",
        f"--name {job}-{{{{ data_interval_start.strftime('%Y-%m') }}}}",
        # the driver advertises its container IP so that executors can reach it
        "--conf spark.driver.host=$(python -c 'import socket; print(socket.gethostbyname(socket.gethostname()))')",
        "--conf spark.driver.bindAddress=0.0.0.0",
        "--conf spark.driver.port=7078 --conf spark.blockManager.port=7079",
        "--conf spark.executor.memory=1g --conf spark.executor.cores=1 --conf spark.cores.max=2",
        "--jars /opt/jars/postgresql.jar",
        f"--py-files {JOBS}/common.py,{JOBS}/transforms.py",
        f"{JOBS}/{job}.py",
        "--start {{ data_interval_start.strftime('%Y-%m') }}",
        "--end {{ data_interval_end.strftime('%Y-%m') }}",
    ])


def months_ready(data_interval_start=None, data_interval_end=None, **_) -> bool:
    """True when every month of the quarter is ingested or not part of the dataset."""
    month, end = data_interval_start.replace(day=1), data_interval_end
    while month < end:
        url = f"{INGEST_URL}/status?month={month.strftime('%Y-%m')}"
        try:
            with urllib.request.urlopen(url, timeout=60) as response:
                status = json.load(response)
        except (OSError, ValueError) as exc:  # service busy or restarting: try again later
            print(f"ingestion service not reachable ({exc!r}); will check again")
            return False
        if status["available_in_source"] and not status["ingested"]:
            print(f"waiting for {status['month']}")
            return False
        month = (month + timedelta(days=32)).replace(day=1)
    return True


@dag(
    dag_id="process_quarterly",
    schedule=CronDataIntervalTimetable("0 2 1 1,4,7,10 *", timezone="UTC"),
    start_date=datetime(2006, 10, 1),
    end_date=datetime(2010, 12, 31),
    catchup=True,
    max_active_runs=1,  # Spark jobs run one quarter at a time on a laptop
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["spark", "quarterly", "features"],
    doc_md=__doc__,
)
def process_quarterly():
    wait = PythonSensor(
        task_id="wait_for_monthly_deliveries",
        python_callable=months_ready,
        mode="reschedule",
        poke_interval=60,
        timeout=6 * 60 * 60,
    )
    clean = BashOperator(
        task_id="spark_clean",
        bash_command=spark_submit("clean"),
        execution_timeout=timedelta(hours=1),
    )
    aggregate = BashOperator(
        task_id="spark_aggregate",
        bash_command=spark_submit("aggregate"),
        execution_timeout=timedelta(hours=1),
    )

    @task
    def check_features(data_interval_start=None) -> dict:
        try:
            import psycopg2 as driver
        except ImportError:
            import psycopg as driver

        quarter = f"{data_interval_start.year}-Q{(data_interval_start.month - 1) // 3 + 1}"
        conn = driver.connect(
            host=os.environ.get("SERVING_DB_HOST", "serving-db"),
            dbname=os.environ.get("SERVING_DB", "features"),
            user="etl_writer",
            password=os.environ["ETL_WRITER_PASSWORD"],
        )
        with conn, conn.cursor() as cur:
            cur.execute("SELECT * FROM features.batch_runs WHERE quarter = %s", (quarter,))
            row = cur.fetchone()
            columns = [c[0] for c in cur.description]
        conn.close()
        if row is None:
            print(f"{quarter}: no data in this quarter")
            return {"quarter": quarter, "status": "no_data"}
        run = dict(zip(columns, row))
        if not run["daily_rows"] or run["clean_rows"] < 0.9 * run["raw_rows"]:
            raise ValueError(f"data quality gate failed for {quarter}: {run}")
        print(json.dumps(run, default=str, indent=1))
        return {"quarter": quarter, "status": "ok", "daily_rows": run["daily_rows"]}

    wait >> clean >> aggregate >> check_features()


process_quarterly()
