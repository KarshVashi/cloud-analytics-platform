"""
Shared utilities for Spark transformations.

Provides common functions for Spark session creation, metrics collection,
and data quality operations.
"""

import json
from datetime import datetime
from pathlib import Path
from typing import Dict, Any, List

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, lit, current_timestamp


def create_spark_session(app_name: str = "SilverTransformation") -> SparkSession:
    """
    Create a local Spark session.

    Args:
        app_name: Name of the Spark application

    Returns:
        SparkSession configured for local execution
    """
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .getOrCreate()
    )

    # Set log level to reduce noise
    spark.sparkContext.setLogLevel("WARN")

    return spark


def write_parquet_partition(
    df: DataFrame,
    output_path: str,
    partition_date: str,
    mode: str = "overwrite"
) -> None:
    """
    Write DataFrame to parquet with date partitioning.

    Args:
        df: DataFrame to write
        output_path: Base output path (e.g., data/silver/customers)
        partition_date: Partition date in YYYY-MM-DD format
        mode: Write mode (overwrite or append)
    """
    partition_path = f"{output_path}/date={partition_date}"

    df.write.mode(mode).parquet(partition_path)


def add_quarantine_metadata(
    df: DataFrame,
    reason: str,
    run_date: str
) -> DataFrame:
    """
    Add quarantine metadata columns to invalid rows.

    Args:
        df: DataFrame with invalid rows
        reason: Quarantine reason code
        run_date: Run date in YYYY-MM-DD format

    Returns:
        DataFrame with quarantine metadata
    """
    return df.withColumn("quarantine_reason", lit(reason)) \
             .withColumn("quarantine_date", lit(run_date)) \
             .withColumn("quarantine_ts", current_timestamp())


def collect_entity_metrics(
    entity: str,
    input_count: int,
    output_count: int,
    quarantine_count: int,
    duplicates_removed: int,
    output_path: str,
    quarantine_path: str,
    job_start: datetime,
    job_end: datetime
) -> Dict[str, Any]:
    """
    Collect metrics for a single entity transformation.

    Args:
        entity: Entity name
        input_count: Number of input rows
        output_count: Number of output rows
        quarantine_count: Number of quarantined rows
        duplicates_removed: Number of duplicates removed
        output_path: Silver output path
        quarantine_path: Quarantine output path
        job_start: Job start timestamp
        job_end: Job end timestamp

    Returns:
        Dictionary with metrics
    """
    return {
        "entity": entity,
        "input_rows": input_count,
        "output_rows": output_count,
        "quarantined_rows": quarantine_count,
        "duplicates_removed": duplicates_removed,
        "output_path": output_path,
        "quarantine_path": quarantine_path,
        "job_start_ts_utc": job_start.strftime('%Y-%m-%dT%H:%M:%SZ'),
        "job_end_ts_utc": job_end.strftime('%Y-%m-%dT%H:%M:%SZ'),
        "duration_seconds": (job_end - job_start).total_seconds()
    }


def write_metrics(
    run_date: str,
    entity_metrics: List[Dict[str, Any]],
    status: str = "success"
) -> Path:
    """
    Write metrics JSON file.

    Args:
        run_date: Run date in YYYY-MM-DD format
        entity_metrics: List of entity metrics dictionaries
        status: Overall job status

    Returns:
        Path to written metrics file
    """
    metrics_dir = Path('observability/runs') / f"run_date={run_date}"
    metrics_dir.mkdir(parents=True, exist_ok=True)

    metrics_path = metrics_dir / 'silver_metrics.json'

    # Load existing metrics if they exist
    existing_entities = []
    if metrics_path.exists():
        with open(metrics_path, 'r') as f:
            existing_data = json.load(f)
            existing_entities = existing_data.get('entities', [])

    # Merge with new metrics (replace if entity already exists)
    entity_names = {m['entity'] for m in entity_metrics}
    merged_entities = [e for e in existing_entities if e['entity'] not in entity_names]
    merged_entities.extend(entity_metrics)

    metrics = {
        'run_date': run_date,
        'run_ts_utc': datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ'),
        'entities': merged_entities,
        'status': status
    }

    with open(metrics_path, 'w') as f:
        json.dump(metrics, f, indent=2)

    return metrics_path


def trim_string_columns(df: DataFrame) -> DataFrame:
    """
    Trim whitespace from all string columns in DataFrame.

    Args:
        df: Input DataFrame

    Returns:
        DataFrame with trimmed string columns
    """
    from pyspark.sql.functions import trim
    from pyspark.sql.types import StringType

    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            df = df.withColumn(field.name, trim(col(field.name)))

    return df
