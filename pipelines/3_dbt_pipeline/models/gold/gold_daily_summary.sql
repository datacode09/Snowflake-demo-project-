{{
    config(
        materialized = 'table',
        tags         = ['gold']
    )
}}

/*
  Gold — Daily Ingestion Summary
  One row per calendar date summarising what was ingested.
  Rebuilt as a full table on each dbt run.
*/

WITH post_stats AS (
    SELECT
        DATE(processed_at)               AS run_date,
        COUNT(DISTINCT post_id)          AS total_posts,
        COUNT(DISTINCT user_id)          AS distinct_authors,
        ROUND(AVG(body_word_count), 2)   AS avg_post_word_count,
        MIN(title_word_count)            AS min_title_words,
        MAX(title_word_count)            AS max_title_words
    FROM {{ ref('silver_posts') }}
    GROUP BY DATE(processed_at)
),

user_stats AS (
    SELECT
        DATE(processed_at)               AS run_date,
        COUNT(DISTINCT user_id)          AS total_users
    FROM {{ ref('silver_users') }}
    GROUP BY DATE(processed_at)
)

SELECT
    COALESCE(p.run_date, u.run_date)  AS summary_date,
    p.total_posts,
    u.total_users,
    p.distinct_authors,
    p.avg_post_word_count,
    p.min_title_words,
    p.max_title_words,
    CURRENT_TIMESTAMP()               AS created_at
FROM post_stats p
FULL OUTER JOIN user_stats u
    ON p.run_date = u.run_date
ORDER BY summary_date DESC
