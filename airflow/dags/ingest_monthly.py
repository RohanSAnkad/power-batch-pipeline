"""DAG A - monthly ingestion.

Every month the ingestion microservice loads the newest delivery into the raw zone
of the HDFS data lake. catchup=True replays all months of the dataset
(December 2006 to November 2010) as if they had arrived one after another.
"""

from __future__ import annotations

import json
import os
import urllib.request
from datetime import datetime, timedelta

from airflow.sdk import dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

INGEST_URL = os.environ.get("INGEST_URL", "http://ingest:8000")


@dag(
    dag_id="ingest_monthly",
    schedule=CronDataIntervalTimetable("0 0 1 * *", timezone="UTC"),
    start_date=datetime(2006, 12, 1),
    end_date=datetime(2010, 11, 30),
    catchup=True,
    max_active_runs=4,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=1)},
    tags=["ingestion", "monthly"],
    doc_md=__doc__,
)
def ingest_monthly():
    @task(execution_timeout=timedelta(minutes=15))
    def ingest_delivery(data_interval_start=None) -> dict:
        month = data_interval_start.strftime("%Y-%m")
        request = urllib.request.Request(f"{INGEST_URL}/ingest?month={month}", method="POST")
        with urllib.request.urlopen(request, timeout=900) as response:  # raises on 4xx/5xx -> retry
            result = json.load(response)
        print(json.dumps(result, indent=1))
        return result

    ingest_delivery()


ingest_monthly()
