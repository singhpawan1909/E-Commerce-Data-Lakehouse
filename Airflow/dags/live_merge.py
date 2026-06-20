"""
live_merge.py

E-Commerce live pipeline.

Flow:
    S3 live/run_ts=<timestamp>/
        ↓
    Databricks Bronze
        ↓
    CDC Merge
        ↓
    Data Quality Checks
        ↓
    Gold Processing
        ↓
    Move live files to live_archive/
        ↓
    Refresh Snowflake
        ↓
    Streamlit dashboard refreshes automatically
"""

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


# Project configuration
TEAM = "pawan"
PROJECT = "ecommerce_lakehouse"

# AWS S3 configuration
AWS_CONN_ID = "aws_default"
BUCKET = "capstone-ecomm-pawan"

LIVE_PREFIX = "live"
LIVE_ARCHIVE_PREFIX = "live_archive"

# Databricks notebook configuration
NOTEBOOK_ROOT = "/Workspace/Users/rajput.pawansingh037@gmail.com/capstone/Notebooks"

BRONZE_NOTEBOOK = f"{NOTEBOOK_ROOT}/run_bronze"
CDC_MERGE_NOTEBOOK = f"{NOTEBOOK_ROOT}/run_cdc"
DQ_NOTEBOOK = f"{NOTEBOOK_ROOT}/run_dq"
GOLD_NOTEBOOK = f"{NOTEBOOK_ROOT}/run_gold"

# Airflow defaults
default_args = {
    "owner": TEAM,
    "depends_on_past": False,
    "retries": 0,
}


def make_serverless_task(task_id, notebook_path, params=None):
    """
    Creates a Databricks Serverless notebook task.
    """

    if params is None:
        params = {}

    return DatabricksSubmitRunOperator(
        task_id=task_id,
        databricks_conn_id="databricks_default",
        json={
            "run_name": task_id,
            "tasks": [
                {
                    "task_key": task_id,
                    "notebook_task": {
                        "notebook_path": notebook_path,
                        "base_parameters": params,
                    },
                    "environment_key": "Default",
                }
            ],
            "environments": [
                {
                    "environment_key": "Default",
                    "spec": {
                        "client": "2",
                    },
                }
            ],
        },
    )


def move_live_files_to_archive():
    """
    Moves all processed files from live/ to live_archive/.

    Example:
        live/run_ts=20260619_145336/orders_dataset.csv

    becomes:
        live_archive/run_ts=20260619_145336/orders_dataset.csv
    """

    # Uses AWS credentials configured in Airflow connection: aws_default
    s3_hook = S3Hook(aws_conn_id=AWS_CONN_ID)
    s3 = s3_hook.get_conn()

    source_prefix = f"{LIVE_PREFIX}/"
    destination_prefix = f"{LIVE_ARCHIVE_PREFIX}/"

    print("Moving processed live files to archive")
    print(f"Source: s3://{BUCKET}/{source_prefix}")
    print(f"Destination: s3://{BUCKET}/{destination_prefix}")

    # Get all files currently available inside live/
    response = s3.list_objects_v2(
        Bucket=BUCKET,
        Prefix=source_prefix,
    )

    source_objects = response.get("Contents", [])

    if not source_objects:
        raise ValueError(
            f"No files found in s3://{BUCKET}/{source_prefix}"
        )

    copied_keys = []

    for source_object in source_objects:
        source_key = source_object["Key"]

        # Ignore empty folder placeholder objects, if any
        if source_key.endswith("/"):
            continue

        # Preserve folder structure after live/
        # Example:
        # run_ts=20260619_145336/orders_dataset.csv
        relative_path = source_key[len(source_prefix):]

        destination_key = f"{destination_prefix}{relative_path}"

        # Copy each source file into live_archive/
        s3.copy_object(
            Bucket=BUCKET,
            CopySource={
                "Bucket": BUCKET,
                "Key": source_key,
            },
            Key=destination_key,
        )

        copied_keys.append(source_key)

        print(
            f"Copied: s3://{BUCKET}/{source_key} "
            f"-> s3://{BUCKET}/{destination_key}"
        )

    # Delete source files only after every file has copied successfully
    s3.delete_objects(
        Bucket=BUCKET,
        Delete={
            "Objects": [{"Key": key} for key in copied_keys],
            "Quiet": True,
        },
    )

    print(
        f"Successfully moved {len(copied_keys)} files "
        f"from live/ to live_archive/."
    )


with DAG(
    dag_id=f"{PROJECT}_live_merge",
    default_args=default_args,
    description=(
        "E-Commerce live pipeline: "
        "Bronze -> CDC Merge -> DQ -> Gold -> Archive -> Snowflake"
    ),
    schedule="*/10 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,

    # Avoid overlapping runs reading and archiving the same live data
    max_active_runs=1,

    tags=[
        PROJECT,
        TEAM,
        "live",
        "cdc",
        "databricks",
        "snowflake",
    ],
) as dag:

    # Reads all new live run_ts folders from S3 and appends them to Bronze
    run_bronze_live = make_serverless_task(
        task_id="run_bronze_live",
        notebook_path=BRONZE_NOTEBOOK,
        params={
            "batch_number": "live",
        },
    )

    # Merges newly ingested Bronze records into CDC target Delta tables
    run_cdc_merge_live = make_serverless_task(
        task_id="run_cdc_merge_live",
        notebook_path=CDC_MERGE_NOTEBOOK,
        params={
            "batch_number": "live",
        },
    )

    # Runs data quality checks for the live CDC data
    run_dq_live = make_serverless_task(
        task_id="run_dq_live",
        notebook_path=DQ_NOTEBOOK,
        params={
            "batch_number": "live",
        },
    )

    # Rebuilds Gold tables and exports Parquet files to s3://.../snowflake/
    run_gold_live = make_serverless_task(
        task_id="run_gold_live",
        notebook_path=GOLD_NOTEBOOK,
        params={
            "batch_number": "live",
        },
    )

    # Archives files only after Bronze, CDC, DQ, and Gold all succeed
    archive_live_files = PythonOperator(
        task_id="move_live_files_to_archive",
        python_callable=move_live_files_to_archive,
    )

    # Reloads Snowflake STAGING tables from the latest Gold Parquet exports
    refresh_snowflake_live = SQLExecuteQueryOperator(
        task_id="refresh_snowflake_live",
        conn_id="snowflake_default",
        split_statements=True,
        sql="""
            USE DATABASE ECOMMERCE_DB;
            USE SCHEMA STAGING;
            USE WAREHOUSE ECOMMERCE_WH;

            TRUNCATE TABLE IF EXISTS STAGING.DIM_CUSTOMERS;

            COPY INTO STAGING.DIM_CUSTOMERS
              FROM @ECOMMERCE_STAGE/dim_customers/
              FILE_FORMAT = (TYPE = 'PARQUET')
              MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
              PATTERN = '.*[.]parquet'
              FORCE = TRUE;

            TRUNCATE TABLE IF EXISTS STAGING.DIM_GEOLOCATION;

            COPY INTO STAGING.DIM_GEOLOCATION
              FROM @ECOMMERCE_STAGE/dim_geolocation/
              FILE_FORMAT = (TYPE = 'PARQUET')
              MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
              PATTERN = '.*[.]parquet'
              FORCE = TRUE;

            TRUNCATE TABLE IF EXISTS STAGING.DIM_PRODUCTS;

            COPY INTO STAGING.DIM_PRODUCTS
              FROM @ECOMMERCE_STAGE/dim_products/
              FILE_FORMAT = (TYPE = 'PARQUET')
              MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
              PATTERN = '.*[.]parquet'
              FORCE = TRUE;

            TRUNCATE TABLE IF EXISTS STAGING.DIM_SELLERS;

            COPY INTO STAGING.DIM_SELLERS
              FROM @ECOMMERCE_STAGE/dim_sellers/
              FILE_FORMAT = (TYPE = 'PARQUET')
              MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
              PATTERN = '.*[.]parquet'
              FORCE = TRUE;

            TRUNCATE TABLE IF EXISTS STAGING.FACT_ORDER_ITEMS;

            COPY INTO STAGING.FACT_ORDER_ITEMS
              FROM @ECOMMERCE_STAGE/fact_order_items/
              FILE_FORMAT = (TYPE = 'PARQUET')
              MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
              PATTERN = '.*[.]parquet'
              FORCE = TRUE;

            TRUNCATE TABLE IF EXISTS STAGING.ORDER_SUMMARY;

            COPY INTO STAGING.ORDER_SUMMARY
              FROM @ECOMMERCE_STAGE/order_summary/
              FILE_FORMAT = (TYPE = 'PARQUET')
              MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
              PATTERN = '.*[.]parquet'
              FORCE = TRUE;

            TRUNCATE TABLE IF EXISTS STAGING.CUSTOMER_METRICS;

            COPY INTO STAGING.CUSTOMER_METRICS
              FROM @ECOMMERCE_STAGE/customer_metrics/
              FILE_FORMAT = (TYPE = 'PARQUET')
              MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
              PATTERN = '.*[.]parquet'
              FORCE = TRUE;

            TRUNCATE TABLE IF EXISTS STAGING.SELLER_PERFORMANCE;

            COPY INTO STAGING.SELLER_PERFORMANCE
              FROM @ECOMMERCE_STAGE/seller_performance/
              FILE_FORMAT = (TYPE = 'PARQUET')
              MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
              PATTERN = '.*[.]parquet'
              FORCE = TRUE;

            TRUNCATE TABLE IF EXISTS STAGING.PRODUCT_PERFORMANCE;

            COPY INTO STAGING.PRODUCT_PERFORMANCE
              FROM @ECOMMERCE_STAGE/product_performance/
              FILE_FORMAT = (TYPE = 'PARQUET')
              MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
              PATTERN = '.*[.]parquet'
              FORCE = TRUE;
        """,
    )

    (
        run_bronze_live
        >> run_cdc_merge_live
        >> run_dq_live
        >> run_gold_live
        >> archive_live_files
        >> refresh_snowflake_live
    )