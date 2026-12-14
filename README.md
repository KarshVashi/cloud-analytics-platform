# cloud-analytics-platform

A daily batch pipeline that moves customer, product and order data through bronze, silver and gold layers, with data-quality gates and a run-metrics store. All input data is synthetic, produced by the scripts in `data_generator/`.

For design detail, see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## How it works

```
generate  ->  ingest  ->  validate  ->  silver  ->  gold  ->  metrics
Faker/CSV     Python      Python        PySpark     dbt       DuckDB
                                        Parquet     DuckDB    anomaly checks
                                                    or Redshift Serverless
```

1. **Generate.** `data_generator/` uses Faker to write customers, products and orders as CSV. A daily script appends new orders for a run date.
2. **Ingest (bronze).** `ingestion/src/ingest_raw_to_landing.py` copies the CSVs into date-partitioned landing folders and writes a run manifest. It can write to the local filesystem or to S3 through `storage_utils.py` (boto3).
3. **Validate.** `validate_raw_landing.py` checks files, required columns, unique keys, types and value ranges, and exits non-zero on failure.
4. **Silver.** Three PySpark jobs (customers, products, orders) cast types, deduplicate and write Parquet. Rows that fail checks go to a quarantine location with a reason code.
5. **Gold.** dbt models (staging views, dimension and fact tables) read the silver Parquet through DuckDB. A `prod_redshift` dbt target and `warehouse/scripts/load_silver_to_redshift.py` provide a Redshift Serverless path.
6. **Observability.** `observability/src/` stores per-run metrics in a DuckDB table, runs freshness, volume and quarantine-rate checks, and writes a run summary.

Airflow orchestrates the steps in the order above as a daily DAG (02:00 UTC, `catchup=False`). It reads local or S3 settings from `config/pipeline_config.yaml`, Airflow Variables, environment variables or the trigger payload.

## Repository layout

| Path | Contents |
|---|---|
| `config/` | Pipeline target settings (local or S3) per environment |
| `data_generator/` | Bootstrap and daily synthetic data scripts |
| `docs/` | Architecture notes and the S3 migration guide |
| `infra/terraform/` | S3 bucket and GitHub OIDC role; `redshift/` holds a separate Redshift Serverless configuration |
| `ingestion/` | Landing ingest, validation, storage abstraction and pytest tests |
| `observability/` | Metrics store, anomaly checks and run summary scripts |
| `orchestration/airflow/` | Airflow DAG, Dockerfile and docker-compose file |
| `transforms/spark/` | PySpark silver jobs and shared utilities |
| `warehouse/` | dbt project (DuckDB and Redshift targets) and the Redshift load script |
| `.github/workflows/` | CI workflows |

## Running it

There is no Makefile or single entry point. Dependencies are pinned in `requirements.txt` (pyspark 3.3.4, which needs a compatible Java, dbt-core 1.7.4, dbt-duckdb, Airflow 2.8.0).

Local, step by step (run from the repo root unless noted; commands come from `docs/ARCHITECTURE.md`):

```bash
cd data_generator && python generate_data.py && cd ..   # one-off bootstrap into data/raw
python data_generator/generate_daily_orders.py --run-date 2026-02-01 --num-orders 500
python ingestion/src/ingest_raw_to_landing.py --run-date 2026-02-01 --overwrite
python ingestion/src/validate_raw_landing.py --run-date 2026-02-01
python transforms/spark/customers_silver.py --run-date 2026-02-01 --mode overwrite
python transforms/spark/products_silver.py --run-date 2026-02-01 --mode overwrite
python transforms/spark/orders_silver.py --run-date 2026-02-01 --mode overwrite
cd warehouse/dbt && export DBT_PROFILES_DIR=$(pwd) && dbt run && dbt test && cd ../..
python observability/src/collect_and_store_metrics.py --run-date 2026-02-01
python observability/src/anomaly_checks.py --run-date 2026-02-01 --lookback-days 7
python observability/src/publish_run_summary.py --run-date 2026-02-01 --status success
```

Airflow: `cd orchestration/airflow && docker compose up -d`. Tests: `pytest ingestion/tests/`.

S3 mode needs an S3 bucket (`infra/terraform/` creates one with `terraform init` and `terraform apply`), AWS credentials, and the `--target s3 --s3-bucket ... --s3-prefix ...` flags described in `docs/S3_MIGRATION_GUIDE.md`. The Redshift path needs a workgroup from `infra/terraform/redshift/` and the `REDSHIFT_HOST`, `REDSHIFT_USER` and `REDSHIFT_PASSWORD` environment variables.

## CI

`.github/workflows/ci.yml` runs on pull requests to `main` and pushes to `main`:

- ruff and black checks
- pytest on `ingestion/tests/`
- `dbt deps`, `dbt debug` and `dbt compile` against DuckDB
- `terraform fmt -check`, `init -backend=false` and `validate` on `infra/terraform`
- an import check of the Airflow DAG

`.github/workflows/terraform_plan.yml` runs on pull requests that touch `infra/terraform/**`. It assumes an AWS role through GitHub OIDC, runs `terraform plan` and posts the output as a PR comment.

## Status and known gaps

- Present in the repo: every stage above, the Airflow DAG, S3 options in the scripts, dbt models with schema tests, and the Terraform and CI configuration.
- Tests: the only pytest suite covers ingestion (`ingestion/tests/`). The Spark jobs, observability scripts and DAG have no unit tests, and CI does not run `dbt run` or `dbt test`.
- The Redshift load script is not a task in the Airflow DAG; it is run separately.
- `docs/ARCHITECTURE.md` describes `fct_orders` as incremental, but `warehouse/dbt/models/marts/fct_orders.sql` sets `materialized='table'`.
- The Terraform Redshift workgroup is set to `publicly_accessible = true`.
- TODO(Karsh): say whether the AWS resources (S3 bucket, Redshift Serverless, OIDC role) are still deployed.
- TODO(Karsh): confirm the run order above on a clean machine and note the Java and Python versions used.
- TODO(Karsh): add anything you plan to change or extend next.

## Licence

MIT. See [LICENSE](LICENSE).
