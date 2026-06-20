"""
batch_pipeline.py
E-Commerce batch pipeline.
Flow:
    S3 staging/batch_N/
        ↓
    S3 raw/batch_N/
        ↓
    Databricks Bronze
        ↓
    Databricks Silver
        ↓
    Databricks DQ
        ↓
    Databricks Gold
        ↓
    Snowflake STAGING refresh
        ↓
    GOLD views + Streamlit dashboard automatically reflect latest data
"""

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator



# PROJECT CONFIGURATION

TEAM = "pawan"
PROJECT = "ecommerce_lakehouse"

# Change this before triggering the DAG


BATCH_ID = "batch_2"

# BATCH_ID = "batch_3"
# BATCH_ID = "batch_4"


# AWS S3 CONFIGURATION


AWS_REGION = "ap-south-1"


AWS_CONN_ID = "aws_default"

BUCKET = "capstone-ecomm-pawan"

STAGING_PREFIX = "staging"
RAW_PREFIX = "raw"


# DATABRICKS CONFIGURATION


NOTEBOOK_ROOT = "/Workspace/Users/rajput.pawansingh037@gmail.com/capstone/Notebooks"

BRONZE_NOTEBOOK = f"{NOTEBOOK_ROOT}/run_bronze"
SILVER_NOTEBOOK = f"{NOTEBOOK_ROOT}/run_silver"
DQ_NOTEBOOK = f"{NOTEBOOK_ROOT}/run_dq"
GOLD_NOTEBOOK = f"{NOTEBOOK_ROOT}/run_gold"


# AIRFLOW DEFAULTS
default_args = {
    "owner": TEAM,
    "depends_on_past": False,
    "retries": 0,
}



# DATABRICKS SERVERLESS TASK HELPER


def make_serverless_task(task_id, notebook_path, params=None):
    """
    Creates a Databricks Serverless notebook task.

    params example:
        {"batch_number": "2"}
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



# S3 HELPER


def move_staging_batch_to_raw():
    """
    Moves all CSV files from:

        s3://capstone-ecomm-pawan/staging/batch_N/

    to:

        s3://capstone-ecomm-pawan/raw/batch_N/

    It copies every file first. Only after all copies succeed,
    it deletes the original staging files.
    """

    # Uses credentials from Airflow Connection:
    # Admin -> Connections -> aws_default
    s3_hook = S3Hook(aws_conn_id=AWS_CONN_ID)
    s3 = s3_hook.get_conn()

    source_prefix = f"{STAGING_PREFIX}/{BATCH_ID}/"
    destination_prefix = f"{RAW_PREFIX}/{BATCH_ID}/"

    print("=" * 70)
    print(f"Moving {BATCH_ID} from STAGING to RAW")
    print("=" * 70)
    print(f"Source      : s3://{BUCKET}/{source_prefix}")
    print(f"Destination : s3://{BUCKET}/{destination_prefix}")
    print(f"AWS Connection ID: {AWS_CONN_ID}")

    response = s3.list_objects_v2(
        Bucket=BUCKET,
        Prefix=source_prefix,
    )

    source_objects = response.get("Contents", [])

    if not source_objects:
        raise ValueError(
            f"No files found in s3://{BUCKET}/{source_prefix}"
        )

    expected_files = {
        "orders_dataset.csv",
        "order_items_dataset.csv",
        "order_payments_dataset.csv",
        "order_reviews_dataset.csv",
    }

    available_files = {
        obj["Key"].split("/")[-1]
        for obj in source_objects
        if not obj["Key"].endswith("/")
    }

    missing_files = expected_files - available_files

    if missing_files:
        raise ValueError(
            f"{BATCH_ID} is incomplete. Missing files: {sorted(missing_files)}"
        )

    copied_keys = []

    for source_object in source_objects:
        source_key = source_object["Key"]

        if source_key.endswith("/"):
            continue

        file_name = source_key.split("/")[-1]
        destination_key = f"{destination_prefix}{file_name}"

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

    # Delete source files only after every copy succeeds.
    s3.delete_objects(
        Bucket=BUCKET,
        Delete={
            "Objects": [{"Key": key} for key in copied_keys],
            "Quiet": True,
        },
    )

    print(f"Successfully moved {len(copied_keys)} files to raw/{BATCH_ID}/")



# DAG


with DAG(
    dag_id=f"{PROJECT}_batch_pipeline",
    default_args=default_args,
    description="E-Commerce batch pipeline: S3 -> Databricks -> Snowflake",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=[PROJECT, TEAM, "batch", "databricks", "snowflake"],
) as dag:

   
    # 1. PROMOTE BATCH FROM STAGING TO RAW
  

    move_batch_to_raw = PythonOperator(
        task_id="move_staging_batch_to_raw",
        python_callable=move_staging_batch_to_raw,
    )

    # 2. DATABRICKS BRONZE
   

    run_bronze = make_serverless_task(
        task_id="run_bronze",
        notebook_path=BRONZE_NOTEBOOK,
        params={
            "batch_number": BATCH_ID.replace("batch_", ""),
        },
    )

   
    # 3. DATABRICKS SILVER
   

    run_silver = make_serverless_task(
        task_id="run_silver",
        notebook_path=SILVER_NOTEBOOK,
        params={
            "batch_number": BATCH_ID.replace("batch_", ""),
        },
    )

  
    # 4. DATABRICKS DATA QUALITY CHECKS
    

    run_dq = make_serverless_task(
        task_id="run_dq",
        notebook_path=DQ_NOTEBOOK,
        params={
            "batch_number": BATCH_ID.replace("batch_", ""),
        },
    )

    
    # 5. DATABRICKS GOLD

    run_gold = make_serverless_task(
        task_id="run_gold",
        notebook_path=GOLD_NOTEBOOK,
        params={
            "batch_number": BATCH_ID.replace("batch_", ""),
        },
    )

    
    # 6. REFRESH SNOWFLAKE STAGING TABLES
   

    refresh_snowflake = SQLExecuteQueryOperator(
        task_id="refresh_snowflake",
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

   
    # TASK DEPENDENCIES
   

    (
        move_batch_to_raw
        >> run_bronze
        >> run_silver
        >> run_dq
        >> run_gold
        >> refresh_snowflake
    )