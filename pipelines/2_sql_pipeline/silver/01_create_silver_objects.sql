-- ============================================================
-- SQL Pipeline — Silver Layer: DDL
-- ============================================================

USE DATABASE MEDALLION_DEMO;
USE SCHEMA   SILVER;

CREATE TABLE IF NOT EXISTS SILVER.POSTS (
    post_id          NUMBER        NOT NULL,
    user_id          NUMBER        NOT NULL,
    title            VARCHAR(1000) NOT NULL,
    body             TEXT,
    title_word_count NUMBER,
    body_word_count  NUMBER,
    batch_id         VARCHAR(50)   NOT NULL,
    processed_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT pk_silver_posts PRIMARY KEY (post_id)
);

CREATE TABLE IF NOT EXISTS SILVER.USERS (
    user_id      NUMBER        NOT NULL,
    name         VARCHAR(200),
    username     VARCHAR(100)  NOT NULL,
    email        VARCHAR(200),
    phone        VARCHAR(50),
    website      VARCHAR(200),
    city         VARCHAR(100),
    company_name VARCHAR(200),
    batch_id     VARCHAR(50)   NOT NULL,
    processed_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT pk_silver_users PRIMARY KEY (user_id)
);
