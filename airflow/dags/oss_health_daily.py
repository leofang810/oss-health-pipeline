"""Runs the whole pipeline for one UTC day: download, clean, store, load, model, export.

Every step can be rerun safely, so a failed or repeated day never duplicates data.
"""
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

PROJECT = "/opt/project"
PYTHON = "/home/airflow/pipeline/bin/python"
DBT = "/home/airflow/pipeline/bin/dbt"

# History starts here. With catchup on, Airflow loads every missing day since this date,
# so an earlier date means a longer backfill. Don't go back before 2026-12-03: the source
# was missing about half its events from 2026-11-03 to 2026-12-02 (see docs/data_model.md).
FIRST_DAY = pendulum.datetime(2026, 12, 7, 3, tz="UTC")

with DAG(
    dag_id="oss_health_daily",
    description="GitHub events to weekly open-source health metrics",
    # At 03:00 UTC, process the day that just ended. {{ ds }} is that day.
    schedule=CronDataIntervalTimetable("0 3 * * *", timezone="UTC"),
    start_date=FIRST_DAY,
    # Also loads days missed while the laptop was off.
    catchup=True,
    # One day at a time, because each day needs disk, network and memory.
    max_active_runs=1,
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=10),
        "retry_exponential_backoff": True,
        "execution_timeout": timedelta(hours=2),
    },
    tags=["oss-health"],
) as dag:
    # The longest step. Retries also cover files that aren't published yet.
    ingest = BashOperator(
        task_id="ingest",
        bash_command=f"cd {PROJECT} && {PYTHON} ingestion/ingest_day.py {{{{ ds }}}}",
    )
    clean = BashOperator(
        task_id="clean",
        bash_command=f"cd {PROJECT} && {PYTHON} spark/clean_events.py data/raw/tracked/{{{{ ds }}}}-*.json.gz",
    )
    upload_to_s3 = BashOperator(
        task_id="upload_to_s3",
        bash_command=f"cd {PROJECT} && {PYTHON} ingestion/upload_day.py {{{{ ds }}}}",
    )
    load_to_snowflake = BashOperator(
        task_id="load_to_snowflake",
        bash_command=f"cd {PROJECT} && {PYTHON} ingestion/load_snowflake.py {{{{ ds }}}}",
    )
    build_models = BashOperator(
        task_id="build_models",
        bash_command=f"cd {PROJECT}/dbt && {DBT} build --profiles-dir . --target snowflake",
    )

    export_dashboard = BashOperator(
        task_id="export_dashboard",
        bash_command=f"cd {PROJECT} && {PYTHON} dashboard/export_data.py",
    )

    ingest >> clean >> upload_to_s3 >> load_to_snowflake >> build_models >> export_dashboard
