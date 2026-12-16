

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PROJECT_DIR = "/opt/traffic"

with DAG(
    dag_id="traffic_train",
    description="Retraining of the 5/10/30-minute speed forecasts every 6 hours",
    schedule="30 1,7,13,19 * * *",  # UTC; = 08:30, 14:30, 20:30, 02:30 in Hanoi
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["traffic"],
) as dag:
    BashOperator(
        task_id="train_forecast",
        bash_command="/home/airflow/ml-venv/bin/python -m forecast.train --out models/speed_forecast.joblib",
        cwd=PROJECT_DIR,
        execution_timeout=timedelta(minutes=30),
    )
