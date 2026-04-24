{{
    config(
        materialized        = 'incremental',
        incremental_strategy= 'append',
        unique_key          = 'raw_id',
        on_schema_change    = 'append_new_columns',
        tags                = ['bronze']
    )
}}

/*
  Bronze — Posts
  Selects new rows from the source table written by the Python ingestion
  process. No transformations: raw_data is kept as VARIANT.
  Incremental append ensures we only process rows added since last run.
*/

SELECT
    raw_id,
    raw_data,
    source_url,
    batch_id,
    ingested_at
FROM {{ source('bronze_raw', 'RAW_POSTS') }}

{% if is_incremental() %}
    WHERE ingested_at > (SELECT MAX(ingested_at) FROM {{ this }})
{% endif %}
