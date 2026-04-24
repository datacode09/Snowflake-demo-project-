-- ============================================================
-- SQL Pipeline — Silver Stored Procedure (pure SQL)
-- Merges bronze VARIANT rows into typed silver tables.
-- ============================================================

USE DATABASE MEDALLION_DEMO;
USE SCHEMA   SILVER;

CREATE OR REPLACE PROCEDURE SILVER.SP_TRANSFORM_TO_SILVER(BATCH_ID VARCHAR)
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
DECLARE
    v_posts_merged NUMBER DEFAULT 0;
    v_users_merged NUMBER DEFAULT 0;
BEGIN

    -- ---- Posts ----
    MERGE INTO SILVER.POSTS AS tgt
    USING (
        SELECT
            raw_data:id::NUMBER                                         AS post_id,
            raw_data:userId::NUMBER                                     AS user_id,
            TRIM(raw_data:title::VARCHAR)                               AS title,
            TRIM(raw_data:body::VARCHAR)                                AS body,
            ARRAY_SIZE(STRTOK_TO_ARRAY(TRIM(raw_data:title::VARCHAR), ' ')) AS title_word_count,
            ARRAY_SIZE(STRTOK_TO_ARRAY(TRIM(raw_data:body::VARCHAR),  ' ')) AS body_word_count,
            batch_id
        FROM BRONZE.RAW_POSTS
        WHERE batch_id = :BATCH_ID
    ) AS src ON tgt.post_id = src.post_id
    WHEN MATCHED THEN UPDATE SET
        user_id          = src.user_id,
        title            = src.title,
        body             = src.body,
        title_word_count = src.title_word_count,
        body_word_count  = src.body_word_count,
        batch_id         = src.batch_id,
        processed_at     = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT
        (post_id, user_id, title, body, title_word_count, body_word_count, batch_id)
    VALUES
        (src.post_id, src.user_id, src.title, src.body,
         src.title_word_count, src.body_word_count, src.batch_id);

    v_posts_merged := SQLROWCOUNT;

    -- ---- Users ----
    MERGE INTO SILVER.USERS AS tgt
    USING (
        SELECT
            raw_data:id::NUMBER                          AS user_id,
            raw_data:name::VARCHAR                       AS name,
            LOWER(TRIM(raw_data:username::VARCHAR))      AS username,
            LOWER(TRIM(raw_data:email::VARCHAR))         AS email,
            raw_data:phone::VARCHAR                      AS phone,
            raw_data:website::VARCHAR                    AS website,
            raw_data:address:city::VARCHAR               AS city,
            raw_data:company:name::VARCHAR               AS company_name,
            batch_id
        FROM BRONZE.RAW_USERS
        WHERE batch_id = :BATCH_ID
    ) AS src ON tgt.user_id = src.user_id
    WHEN MATCHED THEN UPDATE SET
        name         = src.name,
        username     = src.username,
        email        = src.email,
        phone        = src.phone,
        website      = src.website,
        city         = src.city,
        company_name = src.company_name,
        batch_id     = src.batch_id,
        processed_at = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT
        (user_id, name, username, email, phone, website, city, company_name, batch_id)
    VALUES
        (src.user_id, src.name, src.username, src.email,
         src.phone, src.website, src.city, src.company_name, src.batch_id);

    v_users_merged := SQLROWCOUNT;

    RETURN 'posts_merged=' || v_posts_merged::VARCHAR ||
           ' | users_merged=' || v_users_merged::VARCHAR;
END;
$$;

-- CALL SILVER.SP_TRANSFORM_TO_SILVER('<batch_id>');
