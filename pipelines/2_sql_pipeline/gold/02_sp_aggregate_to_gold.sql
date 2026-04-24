-- ============================================================
-- SQL Pipeline — Gold Stored Procedure (pure SQL)
-- Aggregates silver data into gold reporting tables.
-- ============================================================

USE DATABASE MEDALLION_DEMO;
USE SCHEMA   GOLD;

CREATE OR REPLACE PROCEDURE GOLD.SP_AGGREGATE_TO_GOLD(BATCH_ID VARCHAR)
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
BEGIN

    -- ---- User post metrics (full refresh of all users) ----
    MERGE INTO GOLD.USER_POST_METRICS AS tgt
    USING (
        SELECT
            u.user_id,
            u.username,
            u.email,
            u.company_name,
            u.city,
            COUNT(p.post_id)                  AS total_posts,
            ROUND(AVG(p.title_word_count), 2) AS avg_title_word_count,
            ROUND(AVG(p.body_word_count),  2) AS avg_body_word_count,
            MAX(p.title_word_count)            AS max_title_word_count,
            MAX(p.body_word_count)             AS max_body_word_count
        FROM SILVER.USERS u
        LEFT JOIN SILVER.POSTS p ON u.user_id = p.user_id
        GROUP BY u.user_id, u.username, u.email, u.company_name, u.city
    ) AS src ON tgt.user_id = src.user_id
    WHEN MATCHED THEN UPDATE SET
        username             = src.username,
        email                = src.email,
        company_name         = src.company_name,
        city                 = src.city,
        total_posts          = src.total_posts,
        avg_title_word_count = src.avg_title_word_count,
        avg_body_word_count  = src.avg_body_word_count,
        max_title_word_count = src.max_title_word_count,
        max_body_word_count  = src.max_body_word_count,
        refreshed_at         = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT
        (user_id, username, email, company_name, city,
         total_posts, avg_title_word_count, avg_body_word_count,
         max_title_word_count, max_body_word_count)
    VALUES
        (src.user_id, src.username, src.email, src.company_name, src.city,
         src.total_posts, src.avg_title_word_count, src.avg_body_word_count,
         src.max_title_word_count, src.max_body_word_count);

    -- ---- Daily ingestion summary ----
    MERGE INTO GOLD.DAILY_INGESTION_SUMMARY AS tgt
    USING (
        SELECT
            CURRENT_DATE()                   AS summary_date,
            :BATCH_ID                        AS batch_id,
            COUNT(DISTINCT p.post_id)        AS total_posts,
            COUNT(DISTINCT u.user_id)        AS total_users,
            COUNT(DISTINCT p.user_id)        AS distinct_authors,
            ROUND(AVG(p.body_word_count), 2) AS avg_post_words
        FROM SILVER.POSTS p
        LEFT JOIN SILVER.USERS u ON p.user_id = u.user_id
    ) AS src ON tgt.summary_date = src.summary_date
    WHEN MATCHED THEN UPDATE SET
        batch_id         = src.batch_id,
        total_posts      = src.total_posts,
        total_users      = src.total_users,
        distinct_authors = src.distinct_authors,
        avg_post_words   = src.avg_post_words,
        created_at       = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT
        (summary_date, batch_id, total_posts, total_users, distinct_authors, avg_post_words)
    VALUES
        (src.summary_date, src.batch_id, src.total_posts,
         src.total_users, src.distinct_authors, src.avg_post_words);

    RETURN 'Gold aggregation complete for batch ' || :BATCH_ID;
END;
$$;

-- CALL GOLD.SP_AGGREGATE_TO_GOLD('<batch_id>');
