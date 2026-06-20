# E-Commerce Data Lakehouse

> End-to-end batch and live e-commerce analytics platform built with **Amazon S3, Databricks, Delta Lake, Apache Airflow, Snowflake, and Streamlit**.

This project processes e-commerce source data through a medallion lakehouse architecture, supports historical batch ingestion and incremental live CDC processing, publishes curated Gold datasets to Snowflake, and serves analytics through a Streamlit dashboard running inside Snowflake.

![Architecture](./Assets/architecture.png)

---

## Contents

- [Project Overview](#project-overview)
- [Architecture](#architecture)
- [Technology Stack](#technology-stack)
- [Repository Structure](#repository-structure)
- [Data Model](#data-model)
- [Data Lake Layers](#data-lake-layers)
- [Pipeline Workflows](#pipeline-workflows)
- [Airflow Orchestration](#airflow-orchestration)
- [Snowflake Serving Layer](#snowflake-serving-layer)
- [Dashboard](#dashboard)
- [Setup](#setup)
- [Running the Pipelines](#running-the-pipelines)
- [Configuration](#configuration)
- [Data Quality and Idempotency](#data-quality-and-idempotency)
- [Project Screenshots](#project-screenshots)
- [Security Notes](#security-notes)

---

## Project Overview

The project is based on e-commerce transactional data and implements two processing paths:

1. **Historical batch processing** for staged data batches.
2. **Live micro-batch processing** for newly generated transaction files arriving in Amazon S3.

Both workflows produce Delta Lake tables in Databricks, build business-ready Gold datasets, export Gold tables as Parquet files, refresh Snowflake staging tables, and expose the latest information through a Streamlit analytics dashboard.

### Core capabilities

| Capability | Implementation |
|---|---|
| Historical data ingestion | Batch folders are moved from `staging/` to `raw/` and processed one batch at a time |
| Live ingestion | New files arrive in timestamped `live/run_ts=.../` folders |
| Medallion architecture | Bronze, Silver, and Gold Delta Lake layers on Amazon S3 |
| CDC handling | Live Bronze records are merged through a dedicated CDC engine |
| Schema and cleaning rules | Centralized in `Databricks/table_config.py` |
| Data quality | Databricks DQ notebook executed before Gold processing |
| Idempotency | Checkpoint files in S3 track completed batch-stage combinations |
| Orchestration | Apache Airflow DAGs submit Databricks Serverless notebook jobs |
| Warehouse serving | Snowflake STAGING tables plus GOLD views |
| BI application | Streamlit in Snowflake dashboard with filters, KPIs, charts, and detail tables |

---

## Architecture

```text
                          ┌───────────────────────────┐
                          │       Source Data          │
                          │ Historical CSV + Live Data │
                          └─────────────┬─────────────┘
                                        │
                                        ▼
                         ┌─────────────────────────────┐
                         │         Amazon S3           │
                         │ staging/ raw/ live/ archive │
                         └─────────────┬───────────────┘
                                       │
                         ┌─────────────▼───────────────┐
                         │       Apache Airflow        │
                         │ Batch DAG + Live Merge DAG  │
                         └─────────────┬───────────────┘
                                       │
                                       ▼
                  ┌─────────────────────────────────────────┐
                  │                Databricks               │
                  │  Bronze → Silver / CDC → DQ → Gold      │
                  │          Delta Lake on Amazon S3         │
                  └──────────────────┬──────────────────────┘
                                     │
                           Gold Parquet exports
                                     │
                                     ▼
                       ┌───────────────────────────┐
                       │         Snowflake         │
                       │ STAGING tables → GOLD views│
                       └─────────────┬─────────────┘
                                     │
                                     ▼
                       ┌───────────────────────────┐
                       │   Streamlit in Snowflake  │
                       │ E-Commerce BI Dashboard   │
                       └───────────────────────────┘
```

### S3 layout

```text
s3://capstone-ecomm-pawan/
│
├── staging/
│   ├── batch_2/
│   ├── batch_3/
│   └── batch_4/
│
├── raw/
│   └── batch_N/
│
├── live/
│   └── run_ts=<timestamp>/
│       ├── orders_dataset.csv
│       ├── order_items_dataset.csv
│       ├── order_payments_dataset.csv
│       └── order_reviews_dataset.csv
│
├── live_archive/
│   └── run_ts=<timestamp>/
│
├── delta/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── snowflake/
│   ├── dim_customers/
│   ├── dim_geolocation/
│   ├── dim_products/
│   ├── dim_sellers/
│   ├── fact_order_items/
│   ├── order_summary/
│   ├── customer_metrics/
│   ├── seller_performance/
│   └── product_performance/
│
└── checkpoints/
    └── batch_<N>/<stage>.json
```

---

## Technology Stack

| Area | Tools |
|---|---|
| Cloud storage | Amazon S3 |
| Data processing | Databricks Serverless, PySpark |
| Lakehouse format | Delta Lake |
| Orchestration | Apache Airflow |
| Workflow integrations | Airflow Databricks, Amazon, Snowflake, and Common SQL providers |
| Warehouse | Snowflake |
| Dashboard | Streamlit in Snowflake |
| Data format | CSV, Delta, Parquet |
| Source domain | E-commerce order, payment, review, seller, customer, and product data |

---

## Repository Structure

```text
E-Commerce-Data-Lakehouse/
│
├── Airflow/
│   ├── dags/
│   │   ├── batch_pipeline.py
│   │   └── live_merge.py
│   └── requirements.txt
│
├── Databricks/
│   ├── Notebooks/
│   │   ├── run_bronze.ipynb
│   │   ├── run_silver.ipynb
│   │   ├── run_cdc.ipynb
│   │   ├── run_dq.ipynb
│   │   └── run_gold.ipynb
│   │
│   ├── bronze_engine.py
│   ├── silver_engine.py
│   ├── cdc_engine.py
│   ├── gold_engine.py
│   ├── checkpoint_manager.py
│   ├── table_config.py
│   └── utils.py
│
├── Scripts/
│   ├── snowflake_setup.sql
│   └── streamlit_app.py
│
├── Assets/
│   └── architecture.png
│
├── Screenshots/
│   ├── Batch_Pipeline.png
│   ├── Livemerge_Pipeline.png
│   ├── Dagstatus.png
│   ├── S3bucket.png
│   ├── S3bucket_raw.png
│   ├── S3bucket_gold.png
│   ├── S3bucket_snowflake.png
│   ├── S3bucket_livearchive.png
│   ├── Afterbatch1_Dashboard.png
│   ├── Afterbatch2_Dashborad.png
│   ├── Dashboard_part2.png
│   └── Dashboard_part3.png
│
└── README.md
```

---

## Data Model

The processing configuration is centralized in `Databricks/table_config.py`.

### Reference tables

These are slower-changing lookup datasets. They are primarily loaded with the initial historical batch.

| Table | Business purpose | Primary / merge key |
|---|---|---|
| `category_translation` | Maps Portuguese product categories to English names | `product_category_name` |
| `geolocation` | Zip-code-level latitude, longitude, city, and state information | `geolocation_zip_code_prefix` |
| `customers` | Customer identity and location attributes | `customer_id` |
| `sellers` | Seller identity and location attributes | `seller_id` |
| `products` | Product attributes and category information | `product_id` |

### Transactional tables

| Table | Business purpose | Primary / merge key |
|---|---|---|
| `orders` | Order lifecycle and delivery timestamps | `order_id` |
| `order_items` | Product and seller line items per order | `order_id`, `order_item_id` |
| `order_payments` | Payment method, installment, and payment value data | `order_id`, `payment_sequential` |
| `order_reviews` | Customer review scores and review content | `review_id` |

### Gold datasets

| Gold dataset | Description |
|---|---|
| `dim_customers` | Customer dimension |
| `dim_geolocation` | Geography dimension |
| `dim_products` | Product dimension, including translated category information |
| `dim_sellers` | Seller dimension enriched with location coordinates |
| `fact_order_items` | Central analytical fact table at order-item grain |
| `order_summary` | Order-level financial and delivery summary |
| `customer_metrics` | Customer spend, order count, review score, and last-order metrics |
| `seller_performance` | Seller revenue, review, delivery, and on-time performance metrics |
| `product_performance` | Product-level quantity, sales, price, and review metrics |

---

## Data Lake Layers

### Bronze

Bronze is the landing layer for raw source data.

- Reads CSV files from S3.
- Applies source schema casting based on `table_config.py`.
- Adds ingestion/audit context.
- Stores Delta tables under `s3://capstone-ecomm-pawan/delta/bronze/`.
- Supports initial reference ingestion, historical incremental batches, and live files.

### Silver

Silver is the cleaned and standardized layer used by historical batch processing.

- Reads Bronze Delta tables.
- Applies cleaning rules such as trimming, standardizing city/state fields, replacing values, filling nulls, and timestamp conversion.
- Deduplicates records using configured keys.
- Uses Delta Lake `MERGE` operations for upsert-style processing.
- Creates cleaned Delta tables under `s3://capstone-ecomm-pawan/delta/silver/`.
- Enriches products with translated product category names.

### CDC Merge

The live workflow uses a dedicated CDC merge stage after Bronze instead of the historical Silver task.

- Reads newly ingested live Bronze records.
- Applies configured merge keys.
- Merges changes into target Delta tables.
- Supports incremental live processing without reloading historical files.

### Gold

Gold provides business-ready analytical datasets.

- Builds dimensions, fact tables, and aggregate metrics.
- Writes Delta datasets to `s3://capstone-ecomm-pawan/delta/gold/`.
- Exports each Gold dataset as Parquet to `s3://capstone-ecomm-pawan/snowflake/`.
- Supplies the Snowflake serving layer and dashboard.

The central `fact_order_items` table derives:

- `total_amount = price + freight_value`
- `payment_value`
- `avg_installments`
- `review_score`
- `delivery_days`
- `delay_flag`
- `on_time_flag`

---

## Pipeline Workflows

### 1. Historical batch pipeline

Historical batches are processed one at a time.

```text
staging/batch_N/
    ↓
raw/batch_N/
    ↓
Bronze
    ↓
Silver
    ↓
Data Quality
    ↓
Gold + Parquet export
    ↓
Snowflake STAGING refresh
    ↓
Snowflake GOLD views
    ↓
Streamlit dashboard
```

The Airflow DAG is:

```text
Airflow/dags/batch_pipeline.py
```

The batch DAG:

1. Validates that the expected transactional source files are present.
2. Copies data from `staging/batch_N/` to `raw/batch_N/`.
3. Deletes source files from `staging/` only after the copy is complete.
4. Runs Bronze, Silver, DQ, and Gold Databricks notebooks.
5. Reloads Snowflake STAGING tables from Gold Parquet files.
6. Leaves Snowflake GOLD views and Streamlit ready to query the refreshed data.

### 2. Live CDC pipeline

Live data arrives in timestamped folders created by the ingestion process.

```text
live/run_ts=<timestamp>/
    ↓
Bronze live ingestion
    ↓
CDC merge
    ↓
Data Quality
    ↓
Gold + Parquet export
    ↓
live_archive/run_ts=<timestamp>/
    ↓
Snowflake STAGING refresh
    ↓
Snowflake GOLD views
    ↓
Streamlit dashboard
```

The Airflow DAG is:

```text
Airflow/dags/live_merge.py
```

The live DAG is configured with:

```python
schedule="*/10 * * * *"
max_active_runs=1
```

This means it runs every 10 minutes and prevents overlapping runs from reading or archiving the same live source files.

After Gold succeeds, the DAG moves objects from:

```text
live/run_ts=<timestamp>/
```

to:

```text
live_archive/run_ts=<timestamp>/
```

This prevents the same live CSV files from being processed again on the next scheduled run.

> The archive step is intentionally placed after Gold. If Snowflake refresh needs to be retried, the Gold Parquet output is already present under `snowflake/`, so the Snowflake task can be rerun without reprocessing the source CSV files.

---

## Airflow Orchestration

### Required Airflow connections

Create these connections in the Airflow UI.

| Connection ID | Type | Used for |
|---|---|---|
| `aws_default` | Amazon Web Services | S3 copy, move, and archive operations |
| `databricks_default` | Databricks | Submitting Databricks Serverless notebook jobs |
| `snowflake_default` | Snowflake | Refreshing Snowflake STAGING tables |

### Airflow Python dependencies

Install the providers listed in:

```text
Airflow/requirements.txt
```

```text
apache-airflow-providers-databricks
apache-airflow-providers-common-sql
apache-airflow-providers-amazon
apache-airflow-providers-snowflake
```

### Databricks notebook paths

The DAGs expect the notebook root to be configured as:

```python
NOTEBOOK_ROOT = "/Workspace/Users/<your-databricks-user>/capstone/Notebooks"
```

Expected notebook names:

```text
run_bronze
run_silver
run_cdc
run_dq
run_gold
```

Update `NOTEBOOK_ROOT` in both DAGs if your Databricks workspace path differs.

---

## Snowflake Serving Layer

The Snowflake setup script is available at:

```text
Scripts/snowflake_setup.sql
```

### Snowflake objects

```text
Database:  ECOMMERCE_DB
Warehouse: ECOMMERCE_WH
Schemas:
  - STAGING
  - GOLD
```

### Load pattern

```text
Databricks Gold Parquet export
    ↓
Snowflake external stage: ECOMMERCE_STAGE
    ↓
STAGING physical tables
    ↓
GOLD views
    ↓
Streamlit dashboard
```

Snowflake STAGING tables are refreshed with `TRUNCATE` followed by `COPY INTO` from the Parquet folders in S3. Snowflake GOLD objects are views over the STAGING tables, so they automatically reflect newly loaded data.

---

## Dashboard

The Streamlit dashboard code is located at:

```text
Scripts/streamlit_app.py
```

It runs inside Snowflake and uses the active Snowpark session:

```python
from snowflake.snowpark.context import get_active_session

session = get_active_session()
```

### Dashboard features

- Order-status and purchase-date filters
- KPI cards for orders, revenue, average order value, reviews, delivery performance, and delayed orders
- Daily revenue trend
- Orders by status
- Top categories by revenue
- Payment-installment distribution
- Top sellers by revenue
- Delivery performance
- Top customers by lifetime spend
- Top products by sales
- Latest order summary table

The dashboard reads from `ECOMMERCE_DB.GOLD.*` views and caches query results for a short interval to reduce repeated warehouse queries.

---

## Setup

### 1. Configure the S3 bucket

Create or use the bucket:

```text
capstone-ecomm-pawan
```

Create the required prefixes:

```text
staging/
raw/
live/
live_archive/
delta/bronze/
delta/silver/
delta/gold/
snowflake/
checkpoints/
```

### 2. Configure Databricks

1. Upload the `Databricks/` modules and notebooks to your Databricks workspace.
2. Ensure your compute or serverless environment has access to the S3 bucket.
3. Create the Bronze, Silver, and Gold schemas in the active Unity Catalog if they do not already exist:

```sql
CREATE SCHEMA IF NOT EXISTS workspace.bronze;
CREATE SCHEMA IF NOT EXISTS workspace.silver;
CREATE SCHEMA IF NOT EXISTS workspace.gold;
```

4. Update the notebook root path in both Airflow DAGs.

### 3. Configure Airflow

1. Place DAG files under the Airflow DAGs directory:

```text
Airflow/dags/batch_pipeline.py
Airflow/dags/live_merge.py
```

2. Install required provider packages.
3. Create `aws_default`, `databricks_default`, and `snowflake_default` connections.
4. Confirm Airflow can access the S3 bucket, Databricks workspace, and Snowflake warehouse.

### 4. Configure Snowflake

1. Review `Scripts/snowflake_setup.sql`.
2. Replace hard-coded credential values with secure credential management before execution.
3. Run the script to create the database, schemas, warehouse, file format, stage, STAGING tables, and GOLD views.
4. Create a Streamlit app in Snowflake and paste the content from `Scripts/streamlit_app.py`.

---

## Running the Pipelines

### Run a historical batch

In `Airflow/dags/batch_pipeline.py`, select the target batch:

```python
BATCH_ID = "batch_2"

# BATCH_ID = "batch_3"
# BATCH_ID = "batch_4"
```

Place the four transactional CSV files in the matching S3 prefix:

```text
s3://capstone-ecomm-pawan/staging/batch_2/
```

Expected transactional files:

```text
orders_dataset.csv
order_items_dataset.csv
order_payments_dataset.csv
order_reviews_dataset.csv
```

Then manually trigger:

```text
ecommerce_lakehouse_batch_pipeline
```

Repeat with `batch_3` and `batch_4` when ready.

### Run the live pipeline

Place or generate a complete live run folder:

```text
s3://capstone-ecomm-pawan/live/run_ts=20260621_120000/
```

with:

```text
orders_dataset.csv
order_items_dataset.csv
order_payments_dataset.csv
order_reviews_dataset.csv
```

The scheduled DAG is:

```text
ecommerce_lakehouse_live_merge
```

It executes every 10 minutes. You can also trigger it manually from Airflow for testing.

---

## Configuration

### Central table configuration

Use:

```text
Databricks/table_config.py
```

This is the single source of truth for:

- S3 paths
- Source file names
- Source schemas
- Cleaning rules
- Deduplication keys
- Merge keys
- Product enrichment configuration

To add a supported source table, create a new configuration entry and update the relevant engine logic only when required.

### Checkpoints

`Databricks/checkpoint_manager.py` stores completion markers in:

```text
s3://capstone-ecomm-pawan/checkpoints/batch_<number>/<stage>.json
```

A successful historical batch stage stores metadata such as:

```json
{
  "batch": "2",
  "stage": "bronze",
  "status": "completed",
  "rows": 0,
  "completed_at": "YYYY-MM-DDTHH:MM:SSZ"
}
```

This lets historical stages skip batches that were already processed successfully.

---

## Data Quality and Idempotency

### Data quality

The DQ notebook runs after Silver for historical processing and after CDC merge for live processing.

Typical controls include:

- Required-value checks
- Key uniqueness checks
- Referential consistency validation
- Null-rate checks
- Numeric-range checks
- Timestamp and delivery consistency checks

### Idempotency controls

| Scenario | Protection |
|---|---|
| Historical batch is rerun | S3 checkpoints can skip completed Bronze/Silver stages |
| Existing Silver row receives an update | Delta `MERGE` uses configured merge keys |
| Live files have already completed Gold processing | Files are moved from `live/` to `live_archive/` |
| Airflow overlapping live runs | `max_active_runs=1` prevents concurrent duplicate processing |

---

## Project Screenshots

### S3 data lake

![S3 bucket](./Screenshots/S3bucket.png)

### Batch workflow

![Batch pipeline](./Screenshots/Batch_Pipeline.png)

### Live CDC workflow

![Live merge pipeline](./Screenshots/Livemerge_Pipeline.png)

### Airflow status

![Airflow DAG status](./Screenshots/Dagstatus.png)

### Snowflake and dashboard

![Dashboard after batch processing](./Screenshots/Afterbatch2_Dashborad.png)

![Dashboard analytics](./Screenshots/Dashboard_part2.png)

![Dashboard details](./Screenshots/Dashboard_part3.png)

---

## Security Notes

1. **Do not commit cloud credentials to source control.**  
   The Snowflake stage setup should use a Snowflake storage integration, secrets manager, or protected Airflow/Databricks connection instead of hard-coded AWS keys.

2. **Rotate any credentials that were previously committed or shared.**  
   Remove exposed values from `Scripts/snowflake_setup.sql` before pushing this repository to a public remote.

3. **Use least-privilege access.**  
   - Airflow should have only required S3 move/archive permissions.
   - Databricks should have access only to the required S3 prefixes.
   - Snowflake load roles should have only required warehouse, stage, schema, and table privileges.

4. **Do not store personal or production customer data in screenshots, public logs, or public repositories.**

---

## Future Improvements

- Use Snowflake storage integrations instead of static S3 credentials.
- Parameterize `BATCH_ID` with Airflow DAG run configuration rather than changing the DAG source file.
- Add automated test coverage for transformation and DQ rules.
- Use event-driven orchestration for live data arrivals.
- Add a dead-letter or quarantine path for malformed live input files.
- Add audit tables and lineage metadata for every pipeline run.
- Publish pipeline success, failure, and freshness metrics to an observability dashboard.

---

## Team

**E-Commerce Data Lakehouse — Capstone Project**

Built as an end-to-end data engineering implementation covering storage, processing, orchestration, warehousing, and analytics.
