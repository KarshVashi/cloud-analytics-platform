#!/usr/bin/env python3
from __future__ import annotations
"""
Products Silver Layer Transformation

Reads validated products CSV from raw landing and produces cleaned, typed,
deduplicated parquet output in the silver layer.

Supports both local filesystem and AWS S3 storage.

Usage:
    # Local mode
    python transforms/spark/products_silver.py --run-date 2026-02-01

    # S3 mode
    python transforms/spark/products_silver.py --target s3 --s3-bucket my-bucket --s3-prefix cap --run-date 2026-02-01
"""

import argparse
import sys
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, row_number
from pyspark.sql.types import IntegerType, StringType, DoubleType
from pyspark.sql.window import Window

from utils import (
    create_spark_session,
    write_parquet_partition,
    add_quarantine_metadata,
    collect_entity_metrics,
    write_metrics,
    trim_string_columns,
    build_path,
    StorageManager
)


def validate_and_clean_products(df: DataFrame, run_date: str) -> tuple[DataFrame, DataFrame, int]:
    """
    Validate and clean products data.

    Args:
        df: Input DataFrame
        run_date: Run date for quarantine metadata

    Returns:
        Tuple of (valid_df, quarantine_df, duplicates_removed_count)
    """
    # Step 1: Trim string columns
    df = trim_string_columns(df)

    # Step 2: Type casting and validation
    # Cast product_id to int - invalid values become null
    df = df.withColumn("product_id_int", col("product_id").cast(IntegerType()))

    # Cast price to double - invalid values become null
    df = df.withColumn("price_double", col("price").cast(DoubleType()))

    # Step 3: Identify invalid rows for quarantine
    invalid_product_id = df.filter(col("product_id_int").isNull())
    invalid_product_id = add_quarantine_metadata(
        invalid_product_id,
        "invalid_product_id",
        run_date
    )

    invalid_price = df.filter(
        col("product_id_int").isNotNull() & col("price_double").isNull()
    )
    invalid_price = add_quarantine_metadata(
        invalid_price,
        "invalid_price",
        run_date
    )

    # Check for negative prices
    negative_price = df.filter(
        col("product_id_int").isNotNull() &
        col("price_double").isNotNull() &
        (col("price_double") < 0)
    )
    negative_price = add_quarantine_metadata(
        negative_price,
        "negative_price",
        run_date
    )

    # Combine quarantine datasets
    quarantine_df = invalid_product_id.union(invalid_price).union(negative_price)

    # Step 4: Filter to valid rows only
    valid_df = df.filter(
        col("product_id_int").isNotNull() &
        col("price_double").isNotNull() &
        (col("price_double") >= 0)
    )

    # Step 5: Count rows before dedup
    count_before_dedup = valid_df.count()

    # Step 6: Deduplicate by product_id
    # Strategy: Keep the row with the highest price (most recent/valuable)
    window_spec = Window.partitionBy("product_id_int").orderBy(
        col("price_double").desc(),
        col("product_name")  # Tiebreaker for stability
    )

    valid_df = valid_df.withColumn("row_num", row_number().over(window_spec)) \
                       .filter(col("row_num") == 1) \
                       .drop("row_num")

    # Step 7: Count duplicates removed
    count_after_dedup = valid_df.count()
    duplicates_removed = count_before_dedup - count_after_dedup

    # Step 8: Select and rename final columns
    valid_df = valid_df.select(
        col("product_id_int").alias("product_id").cast(IntegerType()),
        col("product_name").cast(StringType()),
        col("category").cast(StringType()),
        col("price_double").alias("price").cast(DoubleType())
    )

    return valid_df, quarantine_df, duplicates_removed


def main():
    """Main transformation workflow."""
    parser = argparse.ArgumentParser(
        description='Transform products data from raw landing to silver layer'
    )
    parser.add_argument(
        '--run-date',
        type=str,
        default=datetime.now().strftime('%Y-%m-%d'),
        help='Run date in YYYY-MM-DD format (default: today)'
    )
    parser.add_argument(
        '--landing-dir',
        type=str,
        default='data/raw_landing',
        help='Raw landing directory (default: data/raw_landing)'
    )
    parser.add_argument(
        '--silver-dir',
        type=str,
        default='data/silver',
        help='Silver output directory (default: data/silver)'
    )
    parser.add_argument(
        '--quarantine-dir',
        type=str,
        default='data/quarantine',
        help='Quarantine directory (default: data/quarantine)'
    )
    parser.add_argument(
        '--mode',
        type=str,
        default='overwrite',
        choices=['overwrite', 'append'],
        help='Write mode (default: overwrite)'
    )
    parser.add_argument(
        '--write-metrics',
        action='store_true',
        default=True,
        help='Write metrics JSON (default: True)'
    )
    parser.add_argument(
        '--target',
        type=str,
        choices=['local', 's3'],
        default='local',
        help='Storage target: local filesystem or S3 (default: local)'
    )
    parser.add_argument(
        '--s3-bucket',
        type=str,
        help='S3 bucket name (required when --target=s3)'
    )
    parser.add_argument(
        '--s3-prefix',
        type=str,
        default='cap',
        help='S3 object prefix for all data (default: cap)'
    )

    args = parser.parse_args()

    # Initialize storage manager
    try:
        storage = StorageManager(
            target=args.target,
            s3_bucket=args.s3_bucket,
            s3_prefix=args.s3_prefix
        )
    except ValueError as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 1

    job_start = datetime.utcnow()

    print(f"Starting products silver transformation for run_date={args.run_date}")
    print(f"Storage target: {args.target}")
    if args.target == 's3':
        print(f"Landing: s3://{args.s3_bucket}/{args.s3_prefix}/{args.landing_dir}")
        print(f"Silver: s3://{args.s3_bucket}/{args.s3_prefix}/{args.silver_dir}")
    else:
        print(f"Landing directory: {args.landing_dir}")
        print(f"Silver directory: {args.silver_dir}")
    print(f"Mode: {args.mode}")
    print("-" * 80)

    # Create Spark session with S3 support if needed
    spark = create_spark_session("ProductsSilverTransformation", enable_s3=(args.target == 's3'))

    try:
        # Build input path
        input_path = build_path(
            f"{args.landing_dir}/products/date={args.run_date}/products.csv",
            args.target,
            args.s3_bucket,
            args.s3_prefix
        )

        # For local, check if file exists
        if args.target == 'local' and not Path(input_path).exists():
            print(f"ERROR: Input file not found: {input_path}", file=sys.stderr)
            return 1

        print(f"Reading from: {input_path}")

        # Read CSV
        df = spark.read.option("header", True).csv(input_path)
        input_count = df.count()
        print(f"Input rows: {input_count:,}")

        # Transform and validate
        print("Transforming and validating data...")
        valid_df, quarantine_df, duplicates_removed = validate_and_clean_products(
            df, args.run_date
        )

        output_count = valid_df.count()
        quarantine_count = quarantine_df.count()

        print(f"Valid rows: {output_count:,}")
        print(f"Quarantined rows: {quarantine_count:,}")
        print(f"Duplicates removed: {duplicates_removed:,}")

        # Build output paths
        silver_output = build_path(
            f"{args.silver_dir}/products",
            args.target,
            args.s3_bucket,
            args.s3_prefix
        )
        quarantine_output = build_path(
            f"{args.quarantine_dir}/products",
            args.target,
            args.s3_bucket,
            args.s3_prefix
        )

        # Write silver parquet
        print(f"\nWriting silver data to: {silver_output}/date={args.run_date}/")
        write_parquet_partition(valid_df, silver_output, args.run_date, args.mode)

        # Write quarantine parquet
        if quarantine_count > 0:
            print(f"Writing quarantine data to: {quarantine_output}/date={args.run_date}/")
            write_parquet_partition(quarantine_df, quarantine_output, args.run_date, args.mode)
        else:
            print("No quarantine data to write")

        job_end = datetime.utcnow()

        # Write metrics
        if args.write_metrics:
            metrics = collect_entity_metrics(
                entity="products",
                input_count=input_count,
                output_count=output_count,
                quarantine_count=quarantine_count,
                duplicates_removed=duplicates_removed,
                output_path=f"{silver_output}/date={args.run_date}",
                quarantine_path=f"{quarantine_output}/date={args.run_date}",
                job_start=job_start,
                job_end=job_end
            )

            metrics_path = write_metrics(storage, args.run_date, [metrics])
            print(f"\n✓ Metrics written to: {metrics_path}")

        print(f"\n✓ Products silver transformation completed successfully")
        print(f"Duration: {(job_end - job_start).total_seconds():.2f}s")

        return 0

    except Exception as e:
        print(f"\nERROR: Transformation failed: {e}", file=sys.stderr)
        import traceback
        traceback.print_exc()
        return 1

    finally:
        spark.stop()


if __name__ == '__main__':
    sys.exit(main())
