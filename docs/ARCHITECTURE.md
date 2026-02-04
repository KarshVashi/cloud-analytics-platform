# Cloud-Native Analytics Platform - Architecture Documentation

## Table of Contents

1. [Executive Summary](#executive-summary)
2. [System Overview](#system-overview)
3. [Architecture Layers](#architecture-layers)
4. [Data Flow](#data-flow)
5. [Technology Stack](#technology-stack)
6. [Component Details](#component-details)
7. [Observability & Monitoring](#observability--monitoring)
8. [Design Decisions](#design-decisions)
9. [Scalability & Future Enhancements](#scalability--future-enhancements)

---

## Executive Summary

The Cloud-Native Analytics Platform is a production-grade data pipeline that demonstrates end-to-end ownership of a modern data engineering workflow. The platform ingests raw operational data (customers, products, orders), validates and transforms it through multiple layers, builds analytics-ready data marts, and provides comprehensive observability with automated quality gates.

**Key Capabilities:**
- Daily incremental data ingestion with partitioning
- Multi-stage data quality validation
- PySpark-based transformations with quarantine handling
- dbt-powered dimensional modeling
- Airflow orchestration with 10 automated tasks
- Anomaly detection with historical baseline comparison
- Queryable metrics store for trend analysis

---

## System Overview

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         ORCHESTRATION LAYER                              │
│                    Apache Airflow (Local Docker)                         │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
        ┌───────────────────────────┼───────────────────────────┐
        │                           │                           │
        ▼                           ▼                           ▼
┌──────────────┐          ┌──────────────┐          ┌──────────────┐
│   SOURCE     │          │   BRONZE     │          │   SILVER     │
│   LAYER      │   ──►    │   (Raw       │   ──►    │  (Cleaned &  │
│              │          │   Landing)   │          │  Validated)  │
│ Daily Orders │          │              │          │              │
│ Generation   │          │ Partitioned  │          │  PySpark     │
│              │          │ by date      │          │  Parquet     │
└──────────────┘          └──────────────┘          └──────────────┘
                                 │                           │
                                 │                           │
                                 ▼                           ▼
                          ┌──────────────┐          ┌──────────────┐
                          │  VALIDATION  │          │   GOLD       │
                          │   LAYER      │          │   LAYER      │
                          │              │          │              │
                          │ Schema +     │          │ dbt + DuckDB │
                          │ Constraints  │          │              │
                          │ + Quality    │          │ Dimensional  │
                          └──────────────┘          │ Models       │
                                                    └──────────────┘
                                                           │
                                                           ▼
                                                  ┌──────────────┐
                                                  │ OBSERVABILITY│
                                                  │   LAYER      │
                                                  │              │
                                                  │ Metrics Store│
                                                  │ + Anomaly    │
                                                  │ Detection    │
                                                  └──────────────┘
```

---

## Architecture Layers

### Layer 0: Source Data Generation
**Purpose:** Simulate a production source system generating daily incremental orders

**Components:**
- `data_generator/generate_data.py` - Bootstrap script (one-time)
- `data_generator/generate_daily_orders.py` - Daily incremental orders

**Data:**
- Customers: 1,000 records (static dimension)
- Products: 200 records (static dimension)
- Orders: Incremental daily (500+ orders/day)

**Output:**
- `data/raw/customers.csv`
- `data/raw/products.csv`
- `data/raw/orders.csv` (append mode)

---

### Layer 1: Raw Landing (Bronze)
**Purpose:** Ingest raw CSV files with Hive-style date partitioning for downstream processing

**Components:**
- `ingestion/src/ingest_raw_to_landing.py`

**Key Features:**
- Date partitioning: `data/raw_landing/<entity>/date=YYYY-MM-DD/*.csv`
- Idempotency via `--overwrite` flag
- Metadata capture (row counts, bytes, columns)
- Run manifest generation

**Output:**
- Partitioned CSV files
- `observability/runs/run_date=YYYY-MM-DD/ingestion_manifest.json`

---

### Layer 2: Validation Layer
**Purpose:** Quality gate to prevent bad data from entering downstream systems

**Components:**
- `ingestion/src/validate_raw_landing.py`

**Validation Rules:**
1. **Existence & Non-empty:** Files exist with header + data rows
2. **Required Columns:** Schema validation against expected columns
3. **Uniqueness:** Primary key constraints (no duplicates)
4. **Data Types:** Numeric/date/timestamp format validation
5. **Constraints:** Range checks (price >= 0, quantity > 0)
6. **Warnings:** Optional checks (email format, allowed values)

**Exit Behavior:**
- Exit code 0: All validations pass
- Exit code 2: Validation failures (stops Airflow DAG)

**Output:**
- `observability/runs/run_date=YYYY-MM-DD/raw_validation_report.json`

---

### Layer 3: Silver Layer (PySpark Transformations)
**Purpose:** Clean, type, deduplicate, and enrich data; quarantine invalid records

**Components:**
- `transforms/spark/utils.py` - Shared Spark utilities
- `transforms/spark/customers_silver.py`
- `transforms/spark/products_silver.py`
- `transforms/spark/orders_silver.py`

**Transformations:**
1. **Type Casting:** String → Integer/Double/Date/Timestamp
2. **Cleaning:** Trim whitespace, normalize values
3. **Deduplication:** Window functions with row_number()
4. **Quarantine:** Invalid rows → separate parquet with reason codes
5. **Enrichment:** Add derived columns (e.g., order_date from order_timestamp)

**Deduplication Strategy:**
- Customers: Keep latest by signup_date
- Products: Keep highest price
- Orders: Keep latest by order_timestamp

**Output:**
- Silver Parquet: `data/silver/<entity>/date=YYYY-MM-DD/*.parquet`
- Quarantine: `data/quarantine/<entity>/date=YYYY-MM-DD/*.parquet`
- Metrics: `observability/runs/run_date=YYYY-MM-DD/silver_metrics.json`

---

### Layer 4: Gold Layer (dbt + DuckDB)
**Purpose:** Build analytics-ready dimensional models with full test coverage

**Components:**
- `warehouse/dbt/models/staging/` - Staging views
- `warehouse/dbt/models/marts/` - Dimension and fact tables

**Data Models:**

**Staging Layer (Views):**
- `stg_customers` - Read from silver customers parquet
- `stg_products` - Read from silver products parquet
- `stg_orders` - Read from silver orders parquet

**Mart Layer (Tables):**
- `dim_customer` - Customer dimension (1,000 rows)
  - Adds: customer_name (first + last)
- `dim_product` - Product dimension (200 rows)
- `fct_orders` - Order fact table (20,000+ rows, **incremental**)
  - Joins products for unit_price
  - Calculates revenue = quantity × unit_price
  - Incremental strategy: only process new order_dates
- `fct_daily_sales` - Daily aggregates (31 days)
  - Metrics: total_orders, total_items, total_revenue, AOV

**Testing:**
- 27 dbt tests covering:
  - Unique/not_null constraints on primary keys
  - Foreign key relationships (orders → customers/products)
  - Accepted values for categorical columns
  - Data integrity (revenue calculation)

**Output:**
- DuckDB database: `warehouse/dbt/analytics.duckdb` (2.3MB)
- dbt artifacts: `warehouse/dbt/target/`

---

## Data Flow

### End-to-End Pipeline Sequence

```
1. GENERATE_DAILY_ORDERS
   ↓ (Append 500 new orders to raw/orders.csv)

2. INGEST_RAW_TO_LANDING
   ↓ (Copy CSVs to partitioned landing zone)

3. VALIDATE_RAW_LANDING
   ↓ (Schema + constraint validation, STOP on failure)

4. SPARK_TRANSFORMATIONS (Parallel)
   ├─ CUSTOMERS_SILVER (1K rows)
   ├─ PRODUCTS_SILVER (200 rows)
   └─ ORDERS_SILVER (20K+ rows)
   ↓ (Write parquet, quarantine bad data)

5. DBT_RUN
   ↓ (Build 7 models: 3 views, 4 tables)

6. DBT_TEST
   ↓ (Run 27 tests, STOP on failure)

7. COLLECT_AND_STORE_METRICS
   ↓ (Extract metrics → DuckDB metrics store)

8. ANOMALY_CHECKS
   ↓ (Freshness, volume, quarantine rate, STOP on failure)

9. PUBLISH_RUN_SUMMARY
   ✓ (Consolidate all metadata)
```

---

## Technology Stack

| Layer | Technology | Purpose |
|-------|------------|---------|
| **Orchestration** | Apache Airflow 2.8 | Workflow scheduling & monitoring |
| **Data Generation** | Python + Faker | Synthetic data creation |
| **Ingestion** | Python + CSV | File-based ingestion |
| **Validation** | Python + CSV | Data quality checks |
| **Transformation** | PySpark 3.3.4 | Distributed data processing |
| **Modeling** | dbt-core 1.7 + dbt-duckdb | SQL-based transformations |
| **Analytics DB** | DuckDB 0.9.2 | Embedded analytical database |
| **Metrics Store** | DuckDB | Observability metrics storage |
| **Testing** | pytest + dbt tests | Quality assurance |
| **Format** | Parquet | Columnar storage format |

---

## Component Details

### 1. Data Generator (`data_generator/`)

**generate_data.py** (Bootstrap - One Time)
- Creates 1,000 customers across 5 countries
- Creates 200 products in 5 categories
- Creates 20,000 initial orders

**generate_daily_orders.py** (Daily - Incremental)
- Generates 500 new orders per day
- Incrementing order_id sequence
- Random customer/product references
- Timestamps within run_date

---

### 2. Ingestion Module (`ingestion/`)

**ingest_raw_to_landing.py**
```python
# CLI
python ingestion/src/ingest_raw_to_landing.py --run-date 2026-02-01 --overwrite

# Creates
data/raw_landing/customers/date=2026-02-01/customers.csv
data/raw_landing/products/date=2026-02-01/products.csv
data/raw_landing/orders/date=2026-02-01/orders.csv

# Manifest
observability/runs/run_date=2026-02-01/ingestion_manifest.json
```

**validate_raw_landing.py**
```python
# CLI
python ingestion/src/validate_raw_landing.py --run-date 2026-02-01

# Exit: 0 (pass) or 2 (fail)
# Report
observability/runs/run_date=2026-02-01/raw_validation_report.json
```

---

### 3. Transformation Module (`transforms/spark/`)

**Shared Utilities (utils.py)**
- `create_spark_session()` - Local Spark session
- `write_parquet_partition()` - Date-partitioned parquet writer
- `add_quarantine_metadata()` - Add reason codes to invalid rows
- `collect_entity_metrics()` - Capture transformation metrics
- `write_metrics()` - Merge and write metrics JSON

**Entity Transformations**
```python
# Customers
python transforms/spark/customers_silver.py --run-date 2026-02-01 --mode overwrite

# Products
python transforms/spark/products_silver.py --run-date 2026-02-01 --mode overwrite

# Orders
python transforms/spark/orders_silver.py --run-date 2026-02-01 --mode overwrite
```

**Quarantine Reasons:**
- Customers: `invalid_customer_id`, `invalid_signup_date`
- Products: `invalid_product_id`, `invalid_price`, `negative_price`
- Orders: `invalid_order_id`, `invalid_customer_id`, `invalid_product_id`, `invalid_quantity`, `invalid_order_timestamp`, `non_positive_quantity`

---

### 4. Warehouse Module (`warehouse/dbt/`)

**Project Structure:**
```
warehouse/dbt/
├── dbt_project.yml          # Project config
├── profiles.yml             # DuckDB connection (repo-local)
├── models/
│   ├── staging/
│   │   ├── stg_customers.sql
│   │   ├── stg_products.sql
│   │   ├── stg_orders.sql
│   │   └── schema.yml
│   └── marts/
│       ├── dim_customer.sql
│       ├── dim_product.sql
│       ├── fct_orders.sql          # INCREMENTAL
│       ├── fct_daily_sales.sql
│       └── schema.yml               # Tests + docs
└── target/                          # Compiled SQL + results
```

**dbt Commands:**
```bash
cd warehouse/dbt
export DBT_PROFILES_DIR=$(pwd)

dbt debug                    # Verify connection
dbt run                      # Build all models
dbt test                     # Run 27 tests
dbt docs generate            # Generate documentation
```

---

### 5. Observability Module (`observability/`)

**Metrics Store (metrics_store.py)**
- DuckDB table: `pipeline_run_metrics`
- 23 columns tracking ingestion, validation, silver, dbt, pipeline status
- Upsert operations (idempotent)
- Historical queries for baseline calculation

**Collect Metrics (collect_and_store_metrics.py)**
```python
python observability/src/collect_and_store_metrics.py --run-date 2026-02-01

# Reads
- ingestion_manifest.json
- raw_validation_report.json
- silver_metrics.json
- dbt artifacts (target/)

# Writes to
observability/metrics.duckdb
```

**Anomaly Checks (anomaly_checks.py)**
```python
python observability/src/anomaly_checks.py --run-date 2026-02-01 --lookback-days 7

# Checks
1. Freshness (landing + silver partitions exist)
2. Volume anomaly (±50% from 7-day median)
3. Quarantine rate (warn >2%, fail >10%)

# Output
observability/runs/run_date=2026-02-01/anomaly_report.json

# Exit: 0 (pass/warn) or 2 (fail)
```

**Run Summary (publish_run_summary.py)**
```python
python observability/src/publish_run_summary.py --run-date 2026-02-01 --status success

# Consolidates all metadata into single JSON
observability/runs/run_date=2026-02-01/run_summary.json
```

---

### 6. Orchestration Module (`orchestration/airflow/`)

**DAG: analytics_pipeline_dag.py**

**Schedule:** Daily at 2 AM UTC
**Max Active Runs:** 1 (serial execution)
**Catchup:** False (no backfill on deploy)

**Tasks:**
1. `generate_daily_orders` - Append new orders
2. `ingest_raw_to_landing` - Copy to landing zone
3. `validate_raw_landing` - Quality gate #1
4. `spark_customers_silver` - Transform customers (parallel)
5. `spark_products_silver` - Transform products (parallel)
6. `spark_orders_silver` - Transform orders (parallel)
7. `dbt_run` - Build gold models
8. `dbt_test` - Quality gate #2
9. `collect_and_store_metrics` - Store in DuckDB
10. `anomaly_checks` - Quality gate #3
11. `publish_run_summary` - Final summary

**Dependencies:**
```python
generate_daily_orders
    >> ingest_raw_to_landing
    >> validate_raw_landing
    >> [spark_customers, spark_products, spark_orders]  # Parallel
    >> dbt_run
    >> dbt_test
    >> collect_and_store_metrics
    >> anomaly_checks
    >> publish_run_summary
```

---

## Observability & Monitoring

### Metrics Collected

**Per Run Date:**
- Ingestion: row counts, bytes, file status
- Validation: pass/fail, error counts, warning counts
- Silver: input/output rows, quarantined rows, duplicates removed
- dbt: models built, tests passed
- Pipeline: overall status

### Quality Gates

**3 Automated Stop Points:**

1. **validate_raw_landing** - Stops if schema/constraint violations
2. **dbt_test** - Stops if referential integrity or uniqueness fails
3. **anomaly_checks** - Stops if:
   - Missing partitions (freshness)
   - Orders volume ±50% from baseline
   - Quarantine rate >10%

### Queryable Metrics

```sql
-- DuckDB queries
SELECT * FROM pipeline_run_metrics
WHERE run_date >= '2026-01-01'
ORDER BY run_date DESC;

-- Trend analysis
SELECT
    run_date,
    silver_output_rows_orders,
    silver_quarantined_rows_orders,
    ROUND(silver_quarantined_rows_orders * 100.0 / silver_input_rows_orders, 2) AS quarantine_rate_pct
FROM pipeline_run_metrics
ORDER BY run_date DESC
LIMIT 30;
```

---

## Design Decisions

### 1. Local-First Architecture
**Decision:** Build locally before cloud migration
**Rationale:**
- Faster iteration and testing
- No cloud costs during development
- Patterns translate directly to S3/Redshift/MWAA

### 2. Parquet for Silver Layer
**Decision:** Use Parquet instead of CSV
**Rationale:**
- Columnar storage (better compression & query performance)
- Schema evolution support
- Type safety (dates/timestamps preserved)

### 3. DuckDB for Analytics
**Decision:** Use DuckDB instead of PostgreSQL/MySQL
**Rationale:**
- Zero configuration (embedded database)
- Excellent parquet integration
- Columnar analytical performance
- 10-100x faster than row-based databases for OLAP

### 4. Incremental dbt Model
**Decision:** Make fct_orders incremental
**Rationale:**
- Handles growing fact table (millions of orders)
- Only processes new dates (efficient)
- Production-ready pattern

### 5. Quarantine vs. Rejection
**Decision:** Quarantine invalid rows instead of dropping
**Rationale:**
- Data loss prevention
- Debugging capability
- Compliance requirements (audit trail)

### 6. Metrics Store in DuckDB
**Decision:** Use same DuckDB tech as analytics warehouse
**Rationale:**
- Single technology to manage
- SQL queries for metrics analysis
- Easy to join with pipeline data

---

## Scalability & Future Enhancements

### Cloud Migration Path

**Phase 1: Storage to S3**
```python
# Update paths in scripts
--landing-dir s3://analytics-bucket/raw_landing/
--silver-dir s3://analytics-bucket/silver/

# Use boto3 for S3 operations
```

**Phase 2: Compute to AWS**
- Spark: EMR or Glue
- dbt: Run on EC2 or Lambda
- Airflow: Migrate to MWAA

**Phase 3: Warehouse Migration**
- DuckDB → Redshift or Snowflake
- Maintain dbt models (same SQL)

### Performance Optimizations

**Current Scale:**
- 20K orders/day
- Single-node Spark (local[*])
- Sub-minute transformations

**For 1M+ Orders/Day:**
- EMR cluster (distributed Spark)
- Partition pruning (date + region)
- Z-ordering for parquet
- Incremental dbt with lookback window

### Additional Features

**Potential Additions:**
1. **Data Lineage:** OpenLineage integration
2. **SCD Type 2:** Snapshot product price changes
3. **Great Expectations:** Advanced data quality
4. **Streaming:** Kafka → Spark Structured Streaming
5. **ML Integration:** Feature store (Feast)
6. **Dashboard:** Metabase/Superset on DuckDB

---

## Conclusion

This platform demonstrates production-grade data engineering practices:

✅ **Layered architecture** (Bronze → Silver → Gold)
✅ **Multiple quality gates** (validation, tests, anomalies)
✅ **Comprehensive observability** (metrics store, anomaly detection)
✅ **Idempotent operations** (safe reruns)
✅ **Scalable patterns** (partitioning, incremental, quarantine)
✅ **Full test coverage** (pytest + dbt tests)
✅ **Automated orchestration** (Airflow DAG)
✅ **Production monitoring** (automated anomaly checks)

The architecture is **cloud-ready** with minimal changes required to migrate from local → AWS.

---

**Last Updated:** 2026-02-01
**Version:** 1.0
**Author:** Analytics Platform Team
