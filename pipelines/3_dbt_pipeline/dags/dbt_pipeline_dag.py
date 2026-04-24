"""
Airflow DAG: dbt Pipeline
Runs dbt commands for each medallion layer tag in sequence.
Schedule: daily at 02:30 UTC (30 min after SQL/notebook pipelines finish ingestion).

Assumes the ingestion step (bronze raw tables) is already done by either
the notebook or SQL pipeline DAG, or a separate upstream DAG.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.external_task import ExternalTaskSensor

DBT_DIR      = str(Path(__file__).parents[1])
DBT_PROFILES = os.getenv("DBT_PROFILES_DIR", os.path.expanduser("~/.dbt"))
DBT_TARGET   = os.getenv("DBT_TARGET", "prod")

DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "retries":          1,
    "retry_delay":      timedelta(minutes=10),
    "email_on_failure": False,
}

DBT_BASE = (
    f"cd {DBT_DIR} && "
    f"dbt --no-use-colors "
    f"--profiles-dir {DBT_PROFILES} "
    f"--target {DBT_TARGET}"
)


with DAG(
    dag_id="dbt_medallion_pipeline",
    default_args=DEFAULT_ARGS,
    description="Medallion pipeline via dbt models (bronze → silver → gold)",
    schedule="30 2 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["medallion", "dbt", "bronze", "silver", "gold"],
) as dag:

    # Wait for the SQL ingestion DAG (or notebook DAG) to finish before dbt runs
    wait_for_ingestion = ExternalTaskSensor(
        task_id="wait_for_bronze_ingestion",
        external_dag_id="sql_medallion_pipeline",   # change to notebook_medallion_pipeline if preferred
        external_task_id="bronze_api_ingestion",
        execution_delta=timedelta(minutes=30),
        timeout=1800,
        mode="reschedule",
        poke_interval=60,
    )

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=f"{DBT_BASE} deps",
    )

    dbt_bronze = BashOperator(
        task_id="dbt_run_bronze",
        bash_command=f"{DBT_BASE} run --select tag:bronze",
    )

    dbt_test_bronze = BashOperator(
        task_id="dbt_test_bronze",
        bash_command=f"{DBT_BASE} test --select tag:bronze",
    )

    dbt_silver = BashOperator(
        task_id="dbt_run_silver",
        bash_command=f"{DBT_BASE} run --select tag:silver",
    )

    dbt_test_silver = BashOperator(
        task_id="dbt_test_silver",
        bash_command=f"{DBT_BASE} test --select tag:silver",
    )

    dbt_gold = BashOperator(
        task_id="dbt_run_gold",
        bash_command=f"{DBT_BASE} run --select tag:gold",
    )

    dbt_test_gold = BashOperator(
        task_id="dbt_test_gold",
        bash_command=f"{DBT_BASE} test --select tag:gold",
    )

    dbt_docs = BashOperator(
        task_id="dbt_generate_docs",
        bash_command=f"{DBT_BASE} docs generate",
        trigger_rule="all_done",
    )

    (
        wait_for_ingestion
        >> dbt_deps
        >> dbt_bronze >> dbt_test_bronze
        >> dbt_silver >> dbt_test_silver
        >> dbt_gold   >> dbt_test_gold
        >> dbt_docs
    )
