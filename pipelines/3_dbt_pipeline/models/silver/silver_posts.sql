{{
    config(
        materialized        = 'incremental',
        incremental_strategy= 'merge',
        unique_key          = 'post_id',
        on_schema_change    = 'append_new_columns',
        tags                = ['silver']
    )
}}

/*
  Silver — Posts
  Extracts typed columns from the VARIANT payload, cleans strings,
  and adds derived word-count fields. MERGE keeps exactly one row per post_id.
*/

WITH ranked AS (
    SELECT
        raw_data:id::NUMBER                                         AS post_id,
        raw_data:userId::NUMBER                                     AS user_id,
        TRIM(raw_data:title::VARCHAR)                               AS title,
        TRIM(raw_data:body::VARCHAR)                                AS body,
        ARRAY_SIZE(STRTOK_TO_ARRAY(TRIM(raw_data:title::VARCHAR), ' ')) AS title_word_count,
        ARRAY_SIZE(STRTOK_TO_ARRAY(TRIM(raw_data:body::VARCHAR),  ' ')) AS body_word_count,
        batch_id,
        ingested_at,
        ROW_NUMBER() OVER (PARTITION BY raw_data:id::NUMBER ORDER BY ingested_at DESC) AS rn
    FROM {{ ref('bronze_posts') }}
    {% if is_incremental() %}
        WHERE ingested_at > (
            SELECT COALESCE(MAX(processed_at), '1900-01-01') FROM {{ this }}
        )
    {% endif %}
)

SELECT
    post_id,
    user_id,
    title,
    body,
    title_word_count,
    body_word_count,
    batch_id,
    CURRENT_TIMESTAMP() AS processed_at
FROM ranked
WHERE rn = 1
  AND post_id IS NOT NULL
