{{
    config(
        materialized        = 'incremental',
        incremental_strategy= 'append',
        unique_key          = 'raw_id',
        on_schema_change    = 'append_new_columns',
        tags                = ['bronze']
    )
}}

SELECT
    raw_id,
    raw_data,
    source_url,
    batch_id,
    ingested_at
FROM {{ source('bronze_raw', 'RAW_USERS') }}

{% if is_incremental() %}
    WHERE ingested_at > (SELECT MAX(ingested_at) FROM {{ this }})
{% endif %}
