{{
    config(
        materialized        = 'incremental',
        incremental_strategy= 'merge',
        unique_key          = 'user_id',
        on_schema_change    = 'append_new_columns',
        tags                = ['silver']
    )
}}

WITH ranked AS (
    SELECT
        raw_data:id::NUMBER                          AS user_id,
        raw_data:name::VARCHAR                       AS name,
        LOWER(TRIM(raw_data:username::VARCHAR))      AS username,
        LOWER(TRIM(raw_data:email::VARCHAR))         AS email,
        raw_data:phone::VARCHAR                      AS phone,
        raw_data:website::VARCHAR                    AS website,
        raw_data:address:city::VARCHAR               AS city,
        raw_data:address:zipcode::VARCHAR            AS zipcode,
        raw_data:company:name::VARCHAR               AS company_name,
        raw_data:company:catchPhrase::VARCHAR        AS company_catchphrase,
        batch_id,
        ingested_at,
        ROW_NUMBER() OVER (PARTITION BY raw_data:id::NUMBER ORDER BY ingested_at DESC) AS rn
    FROM {{ ref('bronze_users') }}
    {% if is_incremental() %}
        WHERE ingested_at > (
            SELECT COALESCE(MAX(processed_at), '1900-01-01') FROM {{ this }}
        )
    {% endif %}
)

SELECT
    user_id,
    name,
    username,
    email,
    phone,
    website,
    city,
    zipcode,
    company_name,
    company_catchphrase,
    batch_id,
    CURRENT_TIMESTAMP() AS processed_at
FROM ranked
WHERE rn = 1
  AND user_id IS NOT NULL
