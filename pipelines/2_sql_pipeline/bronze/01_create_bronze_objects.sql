-- ============================================================
-- SQL Pipeline — Bronze Layer: DDL
-- Run once to create tables; tasks + procedures call these.
-- ============================================================

USE DATABASE MEDALLION_DEMO;
USE SCHEMA   BRONZE;
USE WAREHOUSE DEMO_WH;

-- Raw posts — append-only, one row per API record per batch
CREATE TABLE IF NOT EXISTS BRONZE.RAW_POSTS (
    raw_id      NUMBER        AUTOINCREMENT PRIMARY KEY,
    raw_data    VARIANT       NOT NULL,
    source_url  VARCHAR(500),
    batch_id    VARCHAR(50)   NOT NULL,
    ingested_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Raw users
CREATE TABLE IF NOT EXISTS BRONZE.RAW_USERS (
    raw_id      NUMBER        AUTOINCREMENT PRIMARY KEY,
    raw_data    VARIANT       NOT NULL,
    source_url  VARCHAR(500),
    batch_id    VARCHAR(50)   NOT NULL,
    ingested_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Ingestion audit log
CREATE TABLE IF NOT EXISTS BRONZE.INGESTION_LOG (
    log_id       NUMBER        AUTOINCREMENT PRIMARY KEY,
    batch_id     VARCHAR(50)   NOT NULL,
    entity       VARCHAR(50),
    records_in   NUMBER        DEFAULT 0,
    status       VARCHAR(20)   DEFAULT 'STARTED',  -- STARTED | SUCCESS | FAILED
    error_msg    TEXT,
    started_at   TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    completed_at TIMESTAMP_NTZ
);
