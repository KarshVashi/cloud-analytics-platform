"""
Cloud Analytics Platform — Daily Pipeline DAG

Target-aware orchestration: runs end-to-end in either local or S3 mode.
Configuration is resolved at runtime (not parse time) via the resolve_config task.

Config resolution order (highest priority first):
  1. dag_run.conf  (manual trigger JSON payload)
  2. Airflow Variables  (storage_target, s3_bucket, s3_prefix)
  3. Environment variables  (PIPELINE_TARGET, S3_BUCKET, S3_PREFIX)
  4. config/pipeline_config.yaml  (keyed by PIPELINE_ENV, default: dev)

Pipeline Flow:
    resolve_config
        >> generate_daily_orders          (always local)
        >> ingest_raw_to_landing
        >> validate_raw_landing
        >> [spark_customers, spark_products, spark_orders]   (parallel)
        >> branch_dbt
            |-- [local] >> dbt_run >> dbt_test --+
            |-- [s3]    >> skip_dbt -------------+
                                                 >> collect_and_store_metrics
                                                 >> anomaly_checks
                                                 >> publish_run_summary
"""

import logging
import os
from datetime import datetime, timedelta
from pathlib import Path

import yaml
from airflow import DAG
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule

# ---------------------------------------------------------------------------
# Project root — resolves correctly inside Docker or when run locally
# ---------------------------------------------------------------------------
_DOCKER_ROOT = Path("/usr/local/airflow/project")
PROJECT_ROOT = (
    _DOCKER_ROOT
    if _DOCKER_ROOT.exists()
    else Path(__file__).resolve().parent.parent.parent.parent.absolute()
)
VENV_BIN   = PROJECT_ROOT / "venv" / "bin"
CONFIG_PATH = PROJECT_ROOT / "config" / "pipeline_config.yaml"

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Callable: resolve_config  (PythonOperator)
# ---------------------------------------------------------------------------

def _load_yaml_config(env: str) -> dict:
    """Merge 'default' with the requested environment from pipeline_config.yaml."""
    with open(CONFIG_PATH) as fh:
        raw = yaml.safe_load(fh)
    return {**raw.get("default", {}), **raw.get(env, {})}


def resolve_config_fn(dag_run, ds, ti, **kwargs):
    """
    Resolve the full pipeline config at task-execution time and push
    three XCom keys consumed by every downstream BashOperator:

        run_date  – YYYY-MM-DD (from conf or execution date)
        target    – 'local' | 's3'
        s3_args   – pre-built CLI fragment (empty when local)
    """
    # --- Layer 0: yaml base ---
    pipeline_env = os.environ.get("PIPELINE_ENV", "dev")
    config = _load_yaml_config(pipeline_env)
    logger.info("YAML base (env=%s): %s", pipeline_env, config)

    # --- Layer 1: environment variables ---
    for env_key, cfg_key in [
        ("PIPELINE_TARGET", "target"),
        ("S3_BUCKET",       "s3_bucket"),
        ("S3_PREFIX",       "s3_prefix"),
    ]:
        val = os.environ.get(env_key)
        if val:
            config[cfg_key] = val

    # --- Layer 2: Airflow Variables ---
    for af_key, cfg_key in [
        ("storage_target", "target"),
        ("s3_bucket",      "s3_bucket"),
        ("s3_prefix",      "s3_prefix"),
    ]:
        try:
            val = Variable.get(af_key)
            if val:
                config[cfg_key] = val
        except Exception:  # noqa: variable not defined in Airflow
            pass

    # --- Layer 3: dag_run.conf (highest priority) ---
    conf = dag_run.conf or {}
    for key in ("target", "s3_bucket", "s3_prefix"):
        if key in conf:
            config[key] = conf[key]

    # --- run_date: conf override > execution date (ds) ---
    run_date = conf.get("run_date", ds)

    # --- validation ---
    if config["target"] == "s3" and not config.get("s3_bucket"):
        raise ValueError(
            "s3_bucket must be provided when target=s3. "
            "Set it via dag_run.conf, Airflow Variable, or env var S3_BUCKET."
        )

    # --- build the CLI fragment consumed by BashOperators ---
    s3_args = ""
    if config["target"] == "s3":
        s3_args = (
            f"--target s3 "
            f"--s3-bucket {config['s3_bucket']} "
            f"--s3-prefix {config['s3_prefix']}"
        )

    # --- push to XCom ---
    ti.xcom_push(key="run_date", value=run_date)
    ti.xcom_push(key="target",   value=config["target"])
    ti.xcom_push(key="s3_args",  value=s3_args)

    logger.info(
        "Resolved: target=%s  run_date=%s  s3_args='%s'",
        config["target"], run_date, s3_args,
    )
    return config


# ---------------------------------------------------------------------------
# Callable: branch_dbt  (BranchPythonOperator)
# ---------------------------------------------------------------------------

def branch_dbt_fn(ti, **kwargs):
    """Route to dbt_run (local) or skip_dbt (s3)."""
    target = ti.xcom_pull(task_ids="resolve_config", key="target")
    if target == "s3":
        logger.info("target=s3 — dbt reads local parquet only; skipping dbt tasks")
        return "skip_dbt"
    logger.info("target=local — proceeding with dbt run + test")
    return "dbt_run"


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------

default_args = {
    "owner":            "analytics_platform",
    "depends_on_past":  False,
    "email_on_failure": False,
    "email_on_retry":   False,
    "retries":          1,
    "retry_delay":      timedelta(minutes=5),
}

# Jinja fragments — rendered per-task at execution time from XCom
RUN_DATE = "{{ task_instance.xcom_pull('resolve_config', key='run_date') }}"
S3_ARGS  = "{{ task_instance.xcom_pull('resolve_config', key='s3_args') }}"

with DAG(
    dag_id="cloud_analytics_platform_daily",
    default_args=default_args,
    description="Target-aware daily analytics pipeline (local | s3)",
    schedule_interval="0 2 * * *",          # daily at 02:00 UTC
    start_date=datetime(2026, 2, 1),
    catchup=False,
    max_active_runs=1,
    tags=["analytics", "end-to-end", "s3-aware"],
) as dag:

    # ---------------------------------------------------------------
    # 0  resolve_config
    # ---------------------------------------------------------------
    resolve_config = PythonOperator(
        task_id="resolve_config",
        python_callable=resolve_config_fn,
    )

    # ---------------------------------------------------------------
    # 1  generate_daily_orders  (always local — source simulation)
    # ---------------------------------------------------------------
    generate_daily_orders = BashOperator(
        task_id="generate_daily_orders",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{VENV_BIN}/python data_generator/generate_daily_orders.py "
            f"--run-date {RUN_DATE} "
            "--num-orders 500"
        ),
    )

    # ---------------------------------------------------------------
    # 2  ingest raw → landing
    # ---------------------------------------------------------------
    ingest_raw_to_landing = BashOperator(
        task_id="ingest_raw_to_landing",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{VENV_BIN}/python ingestion/src/ingest_raw_to_landing.py "
            f"--run-date {RUN_DATE} --overwrite "
            f"{S3_ARGS}"
        ),
    )

    # ---------------------------------------------------------------
    # 3  validate raw landing
    # ---------------------------------------------------------------
    validate_raw_landing = BashOperator(
        task_id="validate_raw_landing",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{VENV_BIN}/python ingestion/src/validate_raw_landing.py "
            f"--run-date {RUN_DATE} "
            f"{S3_ARGS}"
        ),
    )

    # ---------------------------------------------------------------
    # 4  spark silver  (3 parallel tasks)
    # ---------------------------------------------------------------
    spark_customers = BashOperator(
        task_id="spark_customers_silver",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{VENV_BIN}/python transforms/spark/customers_silver.py "
            f"--run-date {RUN_DATE} --mode overwrite "
            f"{S3_ARGS}"
        ),
    )

    spark_products = BashOperator(
        task_id="spark_products_silver",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{VENV_BIN}/python transforms/spark/products_silver.py "
            f"--run-date {RUN_DATE} --mode overwrite "
            f"{S3_ARGS}"
        ),
    )

    spark_orders = BashOperator(
        task_id="spark_orders_silver",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{VENV_BIN}/python transforms/spark/orders_silver.py "
            f"--run-date {RUN_DATE} --mode overwrite "
            f"{S3_ARGS}"
        ),
    )

    # ---------------------------------------------------------------
    # 5  dbt  (branch: run locally OR skip when target=s3)
    # ---------------------------------------------------------------
    branch_dbt = BranchPythonOperator(
        task_id="branch_dbt",
        python_callable=branch_dbt_fn,
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"cd {PROJECT_ROOT}/warehouse/dbt && "
            "export DBT_PROFILES_DIR=$(pwd) && "
            f"{VENV_BIN}/dbt run"
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {PROJECT_ROOT}/warehouse/dbt && "
            "export DBT_PROFILES_DIR=$(pwd) && "
            f"{VENV_BIN}/dbt test"
        ),
    )

    skip_dbt = BashOperator(
        task_id="skip_dbt",
        bash_command=(
            'echo "dbt skipped — target=s3; '
            'dbt is not yet configured to read silver parquet from S3"'
        ),
    )

    # ---------------------------------------------------------------
    # 6  observability
    # ---------------------------------------------------------------
    collect_and_store_metrics = BashOperator(
        task_id="collect_and_store_metrics",
        trigger_rule=TriggerRule.NONE_FAILED_OR_SKIPPED,
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{VENV_BIN}/python observability/src/collect_and_store_metrics.py "
            f"--run-date {RUN_DATE} "
            f"{S3_ARGS}"
        ),
    )

    anomaly_checks = BashOperator(
        task_id="anomaly_checks",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{VENV_BIN}/python observability/src/anomaly_checks.py "
            f"--run-date {RUN_DATE} --lookback-days 7 "
            f"{S3_ARGS}"
        ),
    )

    publish_run_summary = BashOperator(
        task_id="publish_run_summary",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{VENV_BIN}/python observability/src/publish_run_summary.py "
            f"--run-date {RUN_DATE} --status success "
            f"{S3_ARGS}"
        ),
    )

    # ---------------------------------------------------------------
    # Dependency wiring
    # ---------------------------------------------------------------
    # Linear head
    (
        resolve_config
        >> generate_daily_orders
        >> ingest_raw_to_landing
        >> validate_raw_landing
        >> [spark_customers, spark_products, spark_orders]
        >> branch_dbt
    )

    # dbt branch edges
    branch_dbt >> dbt_run >> dbt_test >> collect_and_store_metrics
    branch_dbt >> skip_dbt           >> collect_and_store_metrics

    # Linear tail
    (
        collect_and_store_metrics
        >> anomaly_checks
        >> publish_run_summary
    )
