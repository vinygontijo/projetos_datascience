"""Airflow 2.10. Deploy this file in the scheduler's DAG directory."""
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator


with DAG(
    dag_id="payment_close_demo",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["dbt", "reconciliation", "synthetic"],
) as dag:
    BashOperator(
        task_id="build_and_test",
        bash_command="""
            set -eu
            cd "${PAYMENT_CLOSE_ROOT:?Set PAYMENT_CLOSE_ROOT to the project directory}"
            .venv/bin/dbt build --profiles-dir config --fail-fast
        """,
        retries=1,
        retry_delay=timedelta(minutes=5),
        execution_timeout=timedelta(minutes=20),
    )
