"""
Analytics Platform End-to-End Pipeline DAG

Orchestrates the complete data pipeline from source generation through
gold layer modeling with quality gates and observability.

Pipeline Flow:
    generate_daily_orders
        >> ingest_raw_to_landing
        >> validate_raw_landing
        >> [spark_customers, spark_products, spark_orders]
        >> dbt_run
        >> dbt_test
        >> collect_and_store_metrics
        >> anomaly_checks
        >> publish_run_summary
"""

from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.models import Variable

# Get project root directory (3 levels up from dags folder)
# Use resolve() to handle symlinks correctly
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent.parent.absolute()
VENV_BIN = PROJECT_ROOT / 'venv' / 'bin'

# S3 configuration from Airflow Variables (defaults to local mode)
# Set these in Airflow UI (Admin > Variables) to enable S3 mode:
#   storage_target = s3
#   s3_bucket      = your-bucket-name
#   s3_prefix      = cap
STORAGE_TARGET = Variable.get('storage_target', default_var='local')
S3_BUCKET      = Variable.get('s3_bucket', default_var='')
S3_PREFIX      = Variable.get('s3_prefix', default_var='cap')

# Build the S3 CLI fragment (empty string in local mode)
S3_ARGS = (
    f'--target {STORAGE_TARGET} '
    f'--s3-bucket {S3_BUCKET} '
    f'--s3-prefix {S3_PREFIX} '
) if STORAGE_TARGET == 's3' else ''

# Default arguments for all tasks
default_args = {
    'owner': 'analytics_platform',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    'analytics_pipeline',
    default_args=default_args,
    description='End-to-end analytics pipeline with quality gates',
    schedule_interval='0 2 * * *',  # Run daily at 2 AM
    start_date=datetime(2026, 2, 1),
    catchup=False,  # Don't backfill automatically
    max_active_runs=1,  # Only one run at a time
    tags=['analytics', 'end-to-end'],
) as dag:

    # Task 0: Generate Daily Orders (new data source)
    generate_daily_orders = BashOperator(
        task_id='generate_daily_orders',
        bash_command=(
            f'cd {PROJECT_ROOT} && '
            f'{VENV_BIN}/python data_generator/generate_daily_orders.py '
            '--run-date {{ ds }} '
            '--num-orders 500'
        ),
    )

    # Task A: Ingest Raw to Landing
    ingest_raw_to_landing = BashOperator(
        task_id='ingest_raw_to_landing',
        bash_command=(
            f'cd {PROJECT_ROOT} && '
            f'{VENV_BIN}/python ingestion/src/ingest_raw_to_landing.py '
            '--run-date {{ ds }} '
            '--overwrite '
            f'{S3_ARGS}'
        ),
    )

    # Task B: Validate Raw Landing
    validate_raw_landing = BashOperator(
        task_id='validate_raw_landing',
        bash_command=(
            f'cd {PROJECT_ROOT} && '
            f'{VENV_BIN}/python ingestion/src/validate_raw_landing.py '
            '--run-date {{ ds }} '
            f'{S3_ARGS}'
        ),
    )

    # Task C: Spark Silver - Customers
    spark_customers = BashOperator(
        task_id='spark_customers_silver',
        bash_command=(
            f'cd {PROJECT_ROOT} && '
            f'{VENV_BIN}/python transforms/spark/customers_silver.py '
            '--run-date {{ ds }} '
            '--mode overwrite '
            f'{S3_ARGS}'
        ),
    )

    # Task D: Spark Silver - Products
    spark_products = BashOperator(
        task_id='spark_products_silver',
        bash_command=(
            f'cd {PROJECT_ROOT} && '
            f'{VENV_BIN}/python transforms/spark/products_silver.py '
            '--run-date {{ ds }} '
            '--mode overwrite '
            f'{S3_ARGS}'
        ),
    )

    # Task E: Spark Silver - Orders
    spark_orders = BashOperator(
        task_id='spark_orders_silver',
        bash_command=(
            f'cd {PROJECT_ROOT} && '
            f'{VENV_BIN}/python transforms/spark/orders_silver.py '
            '--run-date {{ ds }} '
            '--mode overwrite '
            f'{S3_ARGS}'
        ),
    )

    # Task F: dbt Run (build gold models)
    dbt_run = BashOperator(
        task_id='dbt_run',
        bash_command=(
            f'cd {PROJECT_ROOT}/warehouse/dbt && '
            'export DBT_PROFILES_DIR=$(pwd) && '
            f'{VENV_BIN}/dbt run'
        ),
    )

    # Task G: dbt Test (quality gate)
    dbt_test = BashOperator(
        task_id='dbt_test',
        bash_command=(
            f'cd {PROJECT_ROOT}/warehouse/dbt && '
            'export DBT_PROFILES_DIR=$(pwd) && '
            f'{VENV_BIN}/dbt test'
        ),
    )

    # Task H: Collect and Store Metrics
    collect_and_store_metrics = BashOperator(
        task_id='collect_and_store_metrics',
        bash_command=(
            f'cd {PROJECT_ROOT} && '
            f'{VENV_BIN}/python observability/src/collect_and_store_metrics.py '
            '--run-date {{ ds }} '
            f'{S3_ARGS}'
        ),
    )

    # Task I: Anomaly Checks (quality gate)
    anomaly_checks = BashOperator(
        task_id='anomaly_checks',
        bash_command=(
            f'cd {PROJECT_ROOT} && '
            f'{VENV_BIN}/python observability/src/anomaly_checks.py '
            '--run-date {{ ds }} '
            '--lookback-days 7 '
            f'{S3_ARGS}'
        ),
    )

    # Task J: Publish Run Summary
    publish_run_summary = BashOperator(
        task_id='publish_run_summary',
        bash_command=(
            f'cd {PROJECT_ROOT} && '
            f'{VENV_BIN}/python observability/src/publish_run_summary.py '
            '--run-date {{ ds }} '
            '--status success '
            f'{S3_ARGS}'
        ),
    )

    # Define task dependencies
    (
        generate_daily_orders
        >> ingest_raw_to_landing
        >> validate_raw_landing
        >> [spark_customers, spark_products, spark_orders]
        >> dbt_run
        >> dbt_test
        >> collect_and_store_metrics
        >> anomaly_checks
        >> publish_run_summary
    )
