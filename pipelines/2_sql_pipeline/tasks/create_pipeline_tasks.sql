-- ============================================================
-- SQL Pipeline — Snowflake Tasks (native scheduler)
-- Creates a task chain: bronze → silver → gold
-- Runs daily at 02:00 UTC.
-- ============================================================

USE DATABASE MEDALLION_DEMO;
USE WAREHOUSE DEMO_WH;

-- ---- Root task: bronze ingestion (owns the schedule) ----
CREATE OR REPLACE TASK BRONZE.TASK_INGEST_BRONZE
    WAREHOUSE   = DEMO_WH
    SCHEDULE    = 'USING CRON 0 2 * * * UTC'
    COMMENT     = 'Root task — fetches API data into bronze'
AS
    CALL BRONZE.SP_INGEST_API_TO_BRONZE(
        TO_VARCHAR(CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP()), 'YYYYMMDD_HH24MISS')
    );


-- ---- Child task: silver transformation ----
CREATE OR REPLACE TASK SILVER.TASK_TRANSFORM_SILVER
    WAREHOUSE = DEMO_WH
    AFTER     BRONZE.TASK_INGEST_BRONZE
    COMMENT   = 'Triggered after bronze — parses variants into typed silver tables'
AS
DECLARE
    v_batch VARCHAR;
BEGIN
    -- Derive the same batch_id the bronze task used
    SELECT MAX(batch_id) INTO :v_batch FROM BRONZE.INGESTION_LOG WHERE status = 'SUCCESS';
    CALL SILVER.SP_TRANSFORM_TO_SILVER(:v_batch);
END;


-- ---- Child task: gold aggregation ----
CREATE OR REPLACE TASK GOLD.TASK_AGGREGATE_GOLD
    WAREHOUSE = DEMO_WH
    AFTER     SILVER.TASK_TRANSFORM_SILVER
    COMMENT   = 'Triggered after silver — builds gold aggregates'
AS
DECLARE
    v_batch VARCHAR;
BEGIN
    SELECT MAX(batch_id) INTO :v_batch FROM BRONZE.INGESTION_LOG WHERE status = 'SUCCESS';
    CALL GOLD.SP_AGGREGATE_TO_GOLD(:v_batch);
END;


-- ============================================================
-- Enable tasks (must resume leaf-to-root)
-- ============================================================
ALTER TASK GOLD.TASK_AGGREGATE_GOLD   RESUME;
ALTER TASK SILVER.TASK_TRANSFORM_SILVER RESUME;
ALTER TASK BRONZE.TASK_INGEST_BRONZE  RESUME;


-- ============================================================
-- Operations reference
-- ============================================================
-- Check task history:
--   SELECT * FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
--       SCHEDULED_TIME_RANGE_START => DATEADD('hour', -24, CURRENT_TIMESTAMP())
--   )) ORDER BY SCHEDULED_TIME DESC;
--
-- Pause all:
--   ALTER TASK BRONZE.TASK_INGEST_BRONZE   SUSPEND;
--   ALTER TASK SILVER.TASK_TRANSFORM_SILVER SUSPEND;
--   ALTER TASK GOLD.TASK_AGGREGATE_GOLD    SUSPEND;
--
-- Manual trigger:
--   EXECUTE TASK BRONZE.TASK_INGEST_BRONZE;
