#!/usr/bin/env python3
"""Load silver parquet files from S3 into Redshift raw schema staging tables.

This script is idempotent: it drops and recreates each staging table on every
run, so re-running for the same run_date is always safe.

Usage:
    python load_silver_to_redshift.py --run-date 2026-02-01 --s3-bucket my-bucket

Required environment variables:
    REDSHIFT_HOST      Workgroup endpoint address (from terraform output)
    REDSHIFT_USER      Admin username
    REDSHIFT_PASSWORD  Admin password

Optional environment variables:
    REDSHIFT_PORT      Default: 5439
    REDSHIFT_DB        Default: analytics

Dependencies:
    pip install boto3 pyarrow pandas redshift-connector
"""

import argparse
import io
import os
import sys

import boto3
import pandas as pd
import redshift_connector

# ---------------------------------------------------------------------------
# Schema definitions for each entity's Redshift staging table
# ---------------------------------------------------------------------------
ENTITIES = {
    "customers": {
        "ddl": """
            customer_id INTEGER,
            first_name  VARCHAR(255),
            last_name   VARCHAR(255),
            email       VARCHAR(255),
            country     VARCHAR(50),
            signup_date DATE
        """,
    },
    "products": {
        "ddl": """
            product_id   INTEGER,
            product_name VARCHAR(255),
            category     VARCHAR(255),
            price        FLOAT8
        """,
    },
    "orders": {
        "ddl": """
            order_id        INTEGER,
            customer_id     INTEGER,
            product_id      INTEGER,
            quantity        INTEGER,
            order_timestamp TIMESTAMP,
            order_date      DATE
        """,
    },
}

BATCH_SIZE = 5_000


# ---------------------------------------------------------------------------
# S3 helpers
# ---------------------------------------------------------------------------

def list_s3_parquet_files(s3_client, bucket, prefix, entity, run_date):
    """Return all parquet object keys for the given entity and run_date partition."""
    path = f"{prefix}/data/silver/{entity}/date={run_date}/"
    paginator = s3_client.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=bucket, Prefix=path):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                keys.append(obj["Key"])
    return keys


def read_parquet_from_s3(s3_client, bucket, keys):
    """Download parquet files from S3 and concatenate into a single DataFrame."""
    frames = []
    for key in keys:
        body = s3_client.get_object(Bucket=bucket, Key=key)["Body"].read()
        frames.append(pd.read_parquet(io.BytesIO(body)))
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


# ---------------------------------------------------------------------------
# Redshift helpers
# ---------------------------------------------------------------------------

def connect_redshift():
    """Open a Redshift connection using environment variables."""
    return redshift_connector.connect(
        host=os.environ["REDSHIFT_HOST"],
        port=int(os.environ.get("REDSHIFT_PORT", "5439")),
        database=os.environ.get("REDSHIFT_DB", "analytics"),
        user=os.environ["REDSHIFT_USER"],
        password=os.environ["REDSHIFT_PASSWORD"],
    )


def ensure_raw_table(conn, entity, ddl):
    """Create the raw schema (if absent) and recreate the entity table."""
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS raw")
        cur.execute(f"DROP TABLE IF EXISTS raw.{entity}")
        cur.execute(f"CREATE TABLE raw.{entity} ({ddl})")
    conn.commit()


def insert_dataframe(conn, entity, df):
    """Insert DataFrame rows into raw.<entity> using batched executemany."""
    if df.empty:
        return 0

    columns = list(df.columns)
    col_list = ", ".join(columns)
    placeholders = ", ".join(["%s"] * len(columns))
    sql = f"INSERT INTO raw.{entity} ({col_list}) VALUES ({placeholders})"

    # Convert to plain Python tuples — redshift_connector needs native types
    rows = [tuple(row) for row in df.itertuples(index=False, name=None)]

    total = 0
    with conn.cursor() as cur:
        for i in range(0, len(rows), BATCH_SIZE):
            batch = rows[i : i + BATCH_SIZE]
            cur.executemany(sql, batch)
            total += len(batch)
    conn.commit()
    return total


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Load silver parquet from S3 into Redshift raw schema"
    )
    parser.add_argument(
        "--run-date",
        required=True,
        metavar="YYYY-MM-DD",
        help="Silver partition date to load",
    )
    parser.add_argument(
        "--s3-bucket",
        required=True,
        help="S3 bucket name containing silver data",
    )
    parser.add_argument(
        "--s3-prefix",
        default="cap",
        help="S3 key prefix (default: cap)",
    )
    args = parser.parse_args()

    for var in ("REDSHIFT_HOST", "REDSHIFT_USER", "REDSHIFT_PASSWORD"):
        if var not in os.environ:
            print(f"ERROR: environment variable {var} is not set", file=sys.stderr)
            sys.exit(1)

    s3 = boto3.client("s3")
    conn = connect_redshift()

    try:
        for entity, config in ENTITIES.items():
            print(f"\n[{entity}]")

            keys = list_s3_parquet_files(
                s3, args.s3_bucket, args.s3_prefix, entity, args.run_date
            )
            if not keys:
                print(
                    f"  WARNING: no parquet files found at "
                    f"s3://{args.s3_bucket}/{args.s3_prefix}"
                    f"/data/silver/{entity}/date={args.run_date}/"
                )
                continue

            print(f"  Found {len(keys)} parquet file(s)")
            df = read_parquet_from_s3(s3, args.s3_bucket, keys)
            print(f"  Read {len(df):,} rows")

            ensure_raw_table(conn, entity, config["ddl"])
            n = insert_dataframe(conn, entity, df)
            print(f"  Inserted {n:,} rows into raw.{entity}")
    finally:
        conn.close()

    print("\nDone.")


if __name__ == "__main__":
    main()
