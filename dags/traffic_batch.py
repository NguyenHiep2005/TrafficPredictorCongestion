

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PROJECT_DIR = "/opt/traffic"  # project code and data are mounted here (docker-compose.yml)

with DAG(
    dag_id="traffic_batch",
    description="Spark transform -> PostgreSQL load -> freshness check",
    schedule="@hourly",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,  # each run recomputes everything, so missed hours need no backfill
    max_active_runs=1,  # two Spark runs must never write data/curated at the same time
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["traffic"],
) as dag:
    spark_transform = BashOperator(
        task_id="spark_transform",
        bash_command="python -m spark_jobs.transform_job --input data/raw --output data/curated",
        cwd=PROJECT_DIR,
        execution_timeout=timedelta(minutes=30),
    )

    # Yesterday too: a UTC day keeps changing until its last snapshot arrives,
    # and reloading a partition is idempotent (upsert).
    load_postgres = BashOperator(
        task_id="load_postgres",
        bash_command='python -m load.postgres_loader --input data/curated/clean --since "$(date -u -d yesterday +%F)"',
        cwd=PROJECT_DIR,
        execution_timeout=timedelta(minutes=15),
    )

    check_freshness = BashOperator(
        task_id="check_freshness",
        bash_command="python -m load.quality --max-age-hours 2",
        cwd=PROJECT_DIR,
        retries=0,  # stale data will not fix itself in 5 minutes
    )

    load_segments = BashOperator(
        task_id="load_segments",
        bash_command="python -m load.segments --raw-dir data/raw --per-region 30",
        cwd=PROJECT_DIR,
        execution_timeout=timedelta(minutes=10),
    )

    # dbt's target/ and logs/ go to /tmp: the dbt folder is mounted read-only.
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            "/home/airflow/dbt-venv/bin/dbt build --project-dir dbt --profiles-dir dbt "
            "--target-path /tmp/dbt/target --log-path /tmp/dbt/logs"
        ),
        cwd=PROJECT_DIR,
        execution_timeout=timedelta(minutes=15),
    )

    spark_transform >> load_postgres >> [dbt_build, check_freshness]
    load_segments >> dbt_build
