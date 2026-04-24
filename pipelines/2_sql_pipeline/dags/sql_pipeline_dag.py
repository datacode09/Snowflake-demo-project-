"""
Airflow DAG: SQL Pipeline
Calls Snowflake stored procedures for each medallion layer.
Schedule: daily at 02:00 UTC (mirrors native Snowflake Tasks).
Use this DAG when orchestrating from Airflow instead of Snowflake Tasks.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator

DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": False,
}

SNOWFLAKE_CONN_ID = "snowflake_default"


def _batch_id_sql() -> str:
    """Return the Snowflake expression used as batch_id throughout the run."""
    return "TO_VARCHAR(CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP()), 'YYYYMMDD_HH24MISS')"


with DAG(
    dag_id="sql_medallion_pipeline",
    default_args=DEFAULT_ARGS,
    description="Medallion pipeline via Snowflake stored procedures",
    schedule="0 2 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["medallion", "sql", "snowflake", "bronze", "silver", "gold"],
    params={"snowflake_database": "MEDALLION_DEMO"},
) as dag:

    bronze_ingest = SnowflakeOperator(
        task_id="bronze_api_ingestion",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql=f"CALL MEDALLION_DEMO.BRONZE.SP_INGEST_API_TO_BRONZE({_batch_id_sql()});",
        warehouse="DEMO_WH",
        database="MEDALLION_DEMO",
        schema="BRONZE",
    )

    silver_transform = SnowflakeOperator(
        task_id="silver_transformation",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="""
            DECLARE v_batch VARCHAR;
            BEGIN
                SELECT MAX(batch_id) INTO :v_batch
                  FROM MEDALLION_DEMO.BRONZE.INGESTION_LOG
                 WHERE status = 'SUCCESS';
                CALL MEDALLION_DEMO.SILVER.SP_TRANSFORM_TO_SILVER(:v_batch);
            END;
        """,
        warehouse="DEMO_WH",
        database="MEDALLION_DEMO",
        schema="SILVER",
    )

    gold_aggregate = SnowflakeOperator(
        task_id="gold_aggregation",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="""
            DECLARE v_batch VARCHAR;
            BEGIN
                SELECT MAX(batch_id) INTO :v_batch
                  FROM MEDALLION_DEMO.BRONZE.INGESTION_LOG
                 WHERE status = 'SUCCESS';
                CALL MEDALLION_DEMO.GOLD.SP_AGGREGATE_TO_GOLD(:v_batch);
            END;
        """,
        warehouse="DEMO_WH",
        database="MEDALLION_DEMO",
        schema="GOLD",
    )

    bronze_ingest >> silver_transform >> gold_aggregate
