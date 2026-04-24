# Snowflake Medallion Data Lake — Three Pipeline Demo

End-to-end demonstration of a **Bronze → Silver → Gold** medallion architecture on Snowflake, implemented three different ways. All three pipelines ingest the same public REST API and produce identical gold tables.

```
API (JSONPlaceholder)
        │
        ▼
┌────────────────┐
│   BRONZE       │  Raw JSON as VARIANT — append-only, no transformations
└────────────────┘
        │
        ▼
┌────────────────┐
│   SILVER       │  Typed columns, deduplication, string cleaning, enrichment
└────────────────┘
        │
        ▼
┌────────────────┐
│   GOLD         │  Aggregated, business-ready reporting tables
└────────────────┘
```

---

## Data Source

**JSONPlaceholder** — free public REST API, no auth required.

| Endpoint | Records | Description |
|---|---|---|
| `/posts` | 100 | Blog posts (id, userId, title, body) |
| `/users` | 10 | User profiles (id, name, email, address, company) |

---

## Gold Tables (all pipelines produce these)

| Table | Description |
|---|---|
| `GOLD.USER_POST_METRICS` | Per-user aggregate: post count, avg word counts |
| `GOLD.DAILY_INGESTION_SUMMARY` | Per-day summary of pipeline runs |

---

## Pipeline Comparison

| | Notebook | SQL | dbt |
|---|---|---|---|
| **Ingestion** | Python + `requests` | Snowpark Python SP | Relies on SQL pipeline |
| **Transform** | Python + Snowflake connector | Pure SQL stored procedure | dbt incremental models |
| **Schedule** | Airflow PythonOperator | Snowflake Tasks (native) | Airflow BashOperator |
| **Idempotency** | MERGE in SQL | MERGE in SP | `unique_key` + merge strategy |
| **Testing** | `assert` statements | Row counts | dbt tests + `dbt_expectations` |
| **Best for** | Exploration, ML | Pure SQL teams | dbt-centric stacks |

---

## Quick Start

### 1. Prerequisites

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 2. Environment

```bash
cp .env.example .env
# Edit .env with your Snowflake credentials
```

### 3. Snowflake Bootstrap (run once)

```sql
-- In Snowflake worksheet or SnowSQL:
-- File: setup/init_snowflake.sql
```

---

## Pipeline 1 — Notebook

**Directory**: `pipelines/1_notebook_pipeline/`

```
notebooks/
  01_bronze_api_ingestion.ipynb   ← fetch API → BRONZE.RAW_POSTS / RAW_USERS
  02_silver_transformation.ipynb  ← parse VARIANT → typed SILVER tables (MERGE)
  03_gold_aggregation.ipynb       ← aggregate SILVER → GOLD tables (MERGE)
dags/
  notebook_pipeline_dag.py        ← Airflow DAG using Papermill
```

**Run manually:**
```bash
source .env  # or: set -a && . .env && set +a

jupyter nbconvert --to notebook --execute \
    pipelines/1_notebook_pipeline/notebooks/01_bronze_api_ingestion.ipynb \
    --output /tmp/01_out.ipynb

jupyter nbconvert --to notebook --execute \
    pipelines/1_notebook_pipeline/notebooks/02_silver_transformation.ipynb \
    --output /tmp/02_out.ipynb

jupyter nbconvert --to notebook --execute \
    pipelines/1_notebook_pipeline/notebooks/03_gold_aggregation.ipynb \
    --output /tmp/03_out.ipynb
```

**Schedule via Airflow:**
```bash
airflow dags trigger notebook_medallion_pipeline
```

---

## Pipeline 2 — SQL (Snowflake Native)

**Directory**: `pipelines/2_sql_pipeline/`

```
bronze/
  01_create_bronze_objects.sql    ← DDL for RAW_POSTS, RAW_USERS, INGESTION_LOG
  02_sp_ingest_api_to_bronze.sql  ← Snowpark Python SP: fetch API → bronze
silver/
  01_create_silver_objects.sql    ← DDL for SILVER.POSTS, SILVER.USERS
  02_sp_transform_to_silver.sql   ← SQL SP: MERGE bronze VARIANT → silver typed
gold/
  01_create_gold_objects.sql      ← DDL for GOLD tables
  02_sp_aggregate_to_gold.sql     ← SQL SP: aggregate silver → gold
tasks/
  create_pipeline_tasks.sql       ← Snowflake Tasks: daily 02:00 UTC chain
dags/
  sql_pipeline_dag.py             ← Airflow alternative (SnowflakeOperator)
```

**Run manually in Snowflake:**
```sql
-- Step 1: Create objects
-- Run bronze/01, silver/01, gold/01 in order

-- Step 2: Create stored procedures
-- Run bronze/02, silver/02, gold/02

-- Step 3: Execute the pipeline
CALL MEDALLION_DEMO.BRONZE.SP_INGEST_API_TO_BRONZE(
    TO_VARCHAR(CURRENT_TIMESTAMP(), 'YYYYMMDD_HH24MISS')
);

DECLARE v_batch VARCHAR;
BEGIN
    SELECT MAX(batch_id) INTO :v_batch FROM MEDALLION_DEMO.BRONZE.INGESTION_LOG WHERE status='SUCCESS';
    CALL MEDALLION_DEMO.SILVER.SP_TRANSFORM_TO_SILVER(:v_batch);
    CALL MEDALLION_DEMO.GOLD.SP_AGGREGATE_TO_GOLD(:v_batch);
END;

-- Step 4 (optional): Schedule with Snowflake Tasks
-- Run tasks/create_pipeline_tasks.sql
```

---

## Pipeline 3 — dbt

**Directory**: `pipelines/3_dbt_pipeline/`

```
dbt_project.yml           ← project config (schema mapping, materializations)
profiles.yml.example      ← copy to ~/.dbt/profiles.yml
packages.yml              ← dbt_utils + dbt_expectations
models/
  sources.yml             ← declares BRONZE.RAW_* as dbt sources
  bronze/
    bronze_posts.sql      ← incremental append from source
    bronze_users.sql
  silver/
    silver_posts.sql      ← incremental merge, typed columns + MERGE
    silver_users.sql
  gold/
    gold_user_post_metrics.sql  ← table: per-user aggregates
    gold_daily_summary.sql      ← table: daily pipeline summary
macros/
  generate_schema_name.sql  ← uses BRONZE/SILVER/GOLD as full schema names
dags/
  dbt_pipeline_dag.py      ← Airflow DAG with ExternalTaskSensor + BashOperator
```

**Setup:**
```bash
cp pipelines/3_dbt_pipeline/profiles.yml.example ~/.dbt/profiles.yml
# Edit ~/.dbt/profiles.yml with your credentials

cd pipelines/3_dbt_pipeline
dbt deps
```

**Run manually:**
```bash
cd pipelines/3_dbt_pipeline

# Full run
dbt run

# Layer by layer
dbt run --select tag:bronze
dbt test --select tag:bronze

dbt run --select tag:silver
dbt test --select tag:silver

dbt run --select tag:gold
dbt test --select tag:gold

# Generate docs
dbt docs generate && dbt docs serve
```

> **Note**: dbt does not perform the API ingestion step. Run either the notebook or SQL pipeline first to populate `BRONZE.RAW_POSTS` and `BRONZE.RAW_USERS`. The Airflow DAG (`dbt_pipeline_dag.py`) handles this via an `ExternalTaskSensor`.

---

## Project Structure

```
Snowflake-demo-project-/
├── .env.example
├── .gitignore
├── requirements.txt
├── README.md
├── setup/
│   └── init_snowflake.sql
└── pipelines/
    ├── 1_notebook_pipeline/
    │   ├── notebooks/
    │   │   ├── 01_bronze_api_ingestion.ipynb
    │   │   ├── 02_silver_transformation.ipynb
    │   │   └── 03_gold_aggregation.ipynb
    │   └── dags/
    │       └── notebook_pipeline_dag.py
    ├── 2_sql_pipeline/
    │   ├── bronze/
    │   │   ├── 01_create_bronze_objects.sql
    │   │   └── 02_sp_ingest_api_to_bronze.sql
    │   ├── silver/
    │   │   ├── 01_create_silver_objects.sql
    │   │   └── 02_sp_transform_to_silver.sql
    │   ├── gold/
    │   │   ├── 01_create_gold_objects.sql
    │   │   └── 02_sp_aggregate_to_gold.sql
    │   ├── tasks/
    │   │   └── create_pipeline_tasks.sql
    │   └── dags/
    │       └── sql_pipeline_dag.py
    └── 3_dbt_pipeline/
        ├── dbt_project.yml
        ├── profiles.yml.example
        ├── packages.yml
        ├── models/
        │   ├── sources.yml
        │   ├── bronze/  (bronze_posts.sql, bronze_users.sql, schema.yml)
        │   ├── silver/  (silver_posts.sql, silver_users.sql, schema.yml)
        │   └── gold/    (gold_user_post_metrics.sql, gold_daily_summary.sql, schema.yml)
        ├── macros/
        │   └── generate_schema_name.sql
        └── dags/
            └── dbt_pipeline_dag.py
```
