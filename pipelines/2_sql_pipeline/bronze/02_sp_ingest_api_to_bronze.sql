-- ============================================================
-- SQL Pipeline — Bronze Stored Procedure
-- Uses Snowpark Python to call the REST API and load raw data.
-- ============================================================

USE DATABASE MEDALLION_DEMO;
USE SCHEMA   BRONZE;
USE WAREHOUSE DEMO_WH;

CREATE OR REPLACE PROCEDURE BRONZE.SP_INGEST_API_TO_BRONZE(BATCH_ID VARCHAR)
RETURNS VARCHAR
LANGUAGE PYTHON
RUNTIME_VERSION = '3.10'
PACKAGES = ('snowflake-snowpark-python', 'requests')
HANDLER = 'ingest'
AS
$$
import requests
import json
from datetime import datetime, timezone

POSTS_URL = 'https://jsonplaceholder.typicode.com/posts'
USERS_URL = 'https://jsonplaceholder.typicode.com/users'

def _log(session, batch_id, entity, status, records_in=0, error_msg=None):
    if status == 'STARTED':
        session.sql(f"""
            INSERT INTO BRONZE.INGESTION_LOG (batch_id, entity, records_in, status)
            VALUES ('{batch_id}', '{entity}', {records_in}, 'STARTED')
        """).collect()
    else:
        session.sql(f"""
            UPDATE BRONZE.INGESTION_LOG
               SET status       = '{status}',
                   records_in   = {records_in},
                   error_msg    = {'NULL' if error_msg is None else "'" + str(error_msg).replace("'","''") + "'"},
                   completed_at = CURRENT_TIMESTAMP()
             WHERE batch_id = '{batch_id}' AND entity = '{entity}'
        """).collect()

def _fetch(url):
    resp = requests.get(url, timeout=30)
    resp.raise_for_status()
    return resp.json()

def _bulk_insert(session, table, records, url, batch_id):
    rows = [(json.dumps(r), url, batch_id) for r in records]
    from snowflake.snowpark import Session
    from snowflake.snowpark.functions import parse_json, lit, current_timestamp
    import snowflake.snowpark.types as T

    schema = T.StructType([
        T.StructField('raw_data_str', T.StringType()),
        T.StructField('source_url',   T.StringType()),
        T.StructField('batch_id',     T.StringType()),
    ])
    df = session.create_dataframe(rows, schema=schema)
    df = df.select(
        parse_json(df['raw_data_str']).alias('raw_data'),
        df['source_url'],
        df['batch_id'],
    )
    df.write.mode('append').save_as_table(f'BRONZE.{table}')

def ingest(session, batch_id):
    results = []
    for entity, table, url in [
        ('posts', 'RAW_POSTS', POSTS_URL),
        ('users', 'RAW_USERS', USERS_URL),
    ]:
        _log(session, batch_id, entity, 'STARTED')
        try:
            records = _fetch(url)
            _bulk_insert(session, table, records, url, batch_id)
            _log(session, batch_id, entity, 'SUCCESS', len(records))
            results.append(f'{entity}: {len(records)} rows')
        except Exception as e:
            _log(session, batch_id, entity, 'FAILED', 0, str(e))
            raise RuntimeError(f'Failed ingesting {entity}: {e}') from e
    return ' | '.join(results)
$$;

-- Quick test (uncomment to run manually):
-- CALL BRONZE.SP_INGEST_API_TO_BRONZE(TO_VARCHAR(CURRENT_TIMESTAMP(), 'YYYYMMDD_HH24MISS'));
