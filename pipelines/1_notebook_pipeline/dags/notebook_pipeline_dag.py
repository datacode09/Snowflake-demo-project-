"""
Airflow DAG: Notebook Pipeline
Runs the three medallion notebooks sequentially using Papermill.
Schedule: daily at 02:00 UTC
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

NOTEBOOKS_DIR = Path(__file__).parents[1] / "notebooks"
OUTPUT_DIR    = Path("/tmp/notebook_outputs")

DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": False,
}

SNOWFLAKE_PARAMS = {
    "SNOWFLAKE_ACCOUNT":   os.getenv("SNOWFLAKE_ACCOUNT", ""),
    "SNOWFLAKE_USER":      os.getenv("SNOWFLAKE_USER", ""),
    "SNOWFLAKE_PASSWORD":  os.getenv("SNOWFLAKE_PASSWORD", ""),
    "SNOWFLAKE_ROLE":      os.getenv("SNOWFLAKE_ROLE", "SYSADMIN"),
    "SNOWFLAKE_WAREHOUSE": os.getenv("SNOWFLAKE_WAREHOUSE", "DEMO_WH"),
    "SNOWFLAKE_DATABASE":  os.getenv("SNOWFLAKE_DATABASE", "MEDALLION_DEMO"),
}


def run_notebook(notebook_name: str, extra_params: dict | None = None, **context):
    import papermill as pm

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    batch_id = context["ds_nodash"] + "_" + context["ts_nodash"][:6]

    params = {"batch_id": batch_id, "dry_run": False}
    if extra_params:
        params.update(extra_params)

    input_path  = NOTEBOOKS_DIR / notebook_name
    output_path = OUTPUT_DIR / f"{context['run_id']}_{notebook_name}"

    pm.execute_notebook(
        str(input_path),
        str(output_path),
        parameters=params,
        kernel_name="python3",
    )
    return str(output_path)


with DAG(
    dag_id="notebook_medallion_pipeline",
    default_args=DEFAULT_ARGS,
    description="End-to-end medallion pipeline using Jupyter notebooks",
    schedule="0 2 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["medallion", "notebook", "bronze", "silver", "gold"],
) as dag:

    bronze_task = PythonOperator(
        task_id="bronze_api_ingestion",
        python_callable=run_notebook,
        op_kwargs={"notebook_name": "01_bronze_api_ingestion.ipynb"},
    )

    silver_task = PythonOperator(
        task_id="silver_transformation",
        python_callable=run_notebook,
        op_kwargs={"notebook_name": "02_silver_transformation.ipynb"},
    )

    gold_task = PythonOperator(
        task_id="gold_aggregation",
        python_callable=run_notebook,
        op_kwargs={"notebook_name": "03_gold_aggregation.ipynb"},
    )

    bronze_task >> silver_task >> gold_task
