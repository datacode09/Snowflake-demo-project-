-- ============================================================
-- SQL Pipeline — Gold Layer: DDL
-- ============================================================

USE DATABASE MEDALLION_DEMO;
USE SCHEMA   GOLD;

CREATE TABLE IF NOT EXISTS GOLD.USER_POST_METRICS (
    user_id              NUMBER        NOT NULL,
    username             VARCHAR(100),
    email                VARCHAR(200),
    company_name         VARCHAR(200),
    city                 VARCHAR(100),
    total_posts          NUMBER,
    avg_title_word_count FLOAT,
    avg_body_word_count  FLOAT,
    max_title_word_count NUMBER,
    max_body_word_count  NUMBER,
    refreshed_at         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT pk_gold_user_metrics PRIMARY KEY (user_id)
);

CREATE TABLE IF NOT EXISTS GOLD.DAILY_INGESTION_SUMMARY (
    summary_date     DATE          NOT NULL,
    batch_id         VARCHAR(50),
    total_posts      NUMBER,
    total_users      NUMBER,
    distinct_authors NUMBER,
    avg_post_words   FLOAT,
    created_at       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT pk_daily_summary PRIMARY KEY (summary_date)
);
