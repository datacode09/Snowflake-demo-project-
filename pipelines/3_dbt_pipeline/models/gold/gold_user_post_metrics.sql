{{
    config(
        materialized = 'table',
        tags         = ['gold']
    )
}}

/*
  Gold — User Post Metrics
  Full-refresh table rebuilt on every dbt run.
  One row per user with aggregated post statistics.
*/

SELECT
    u.user_id,
    u.username,
    u.email,
    u.company_name,
    u.city,
    COUNT(p.post_id)                   AS total_posts,
    ROUND(AVG(p.title_word_count), 2)  AS avg_title_word_count,
    ROUND(AVG(p.body_word_count),  2)  AS avg_body_word_count,
    MAX(p.title_word_count)             AS max_title_word_count,
    MAX(p.body_word_count)              AS max_body_word_count,
    MIN(p.post_id)                      AS first_post_id,
    MAX(p.post_id)                      AS last_post_id,
    CURRENT_TIMESTAMP()                 AS refreshed_at
FROM {{ ref('silver_users') }} u
LEFT JOIN {{ ref('silver_posts') }} p
    ON u.user_id = p.user_id
GROUP BY
    u.user_id, u.username, u.email, u.company_name, u.city
