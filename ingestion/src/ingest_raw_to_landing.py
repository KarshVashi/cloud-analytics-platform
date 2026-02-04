#!/usr/bin/env python3
"""
Raw to Raw Landing Ingestion Script

Ingests CSV files from raw storage and writes them to a landing zone
with Hive-style date partitioning. Generates run manifest for observability.

Supports both local filesystem and AWS S3 storage.

Usage:
    # Local mode
    python ingest_raw_to_landing.py --run-date 2026-02-01 --overwrite

    # S3 mode
    python ingest_raw_to_landing.py --target s3 --s3-bucket my-bucket --s3-prefix cap --run-date 2026-02-01 --overwrite
"""

import argparse
import csv
import json
import os
import shutil
import sys
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Any

from storage_utils import StorageManager


def get_csv_metadata(file_path: Path) -> Dict[str, Any]:
    """
    Extract metadata from a CSV file.

    Args:
        file_path: Path to the CSV file

    Returns:
        Dictionary containing rows, columns, and bytes
    """
    try:
        with open(file_path, 'r', encoding='utf-8') as f:
            reader = csv.reader(f)
            header = next(reader)
            row_count = sum(1 for _ in reader)

        file_size = file_path.stat().st_size

        return {
            'rows': row_count,
            'columns': header,
            'bytes': file_size
        }
    except Exception as e:
        raise ValueError(f"Failed to read CSV metadata from {file_path}: {e}")


def derive_entity_name(file_path: Path) -> str:
    """
    Derive entity name from filename (filename without extension).

    Args:
        file_path: Path to the file

    Returns:
        Entity name (e.g., 'customers' from 'customers.csv')
    """
    return file_path.stem


def ensure_partition_directory(
    storage: StorageManager,
    landing_dir: str,
    entity: str,
    run_date: str,
    overwrite: bool
) -> str:
    """
    Create or validate partition directory for the entity and run date.

    Args:
        storage: StorageManager instance
        landing_dir: Base landing directory (relative path)
        entity: Entity name
        run_date: Run date in YYYY-MM-DD format
        overwrite: Whether to overwrite existing partition

    Returns:
        Partition path (relative, e.g., 'data/raw_landing/orders/date=2026-02-01')

    Raises:
        FileExistsError: If partition exists and overwrite is False
    """
    partition_path = f"{landing_dir}/{entity}/date={run_date}"

    # Check if partition exists
    if storage.exists(partition_path):
        if not overwrite:
            full_path = storage.get_full_path(partition_path)
            raise FileExistsError(
                f"Partition already exists: {full_path}\n"
                f"Use --overwrite flag to replace existing data."
            )
        else:
            full_path = storage.get_full_path(partition_path)
            print(f"Removing existing partition: {full_path}")
            storage.delete_prefix(partition_path)

    # For local storage, ensure directory exists
    if storage.target == 'local':
        Path(partition_path).mkdir(parents=True, exist_ok=True)

    return partition_path


def copy_file_to_landing(
    storage: StorageManager,
    source_path: Path,
    partition_path: str,
    entity: str
) -> Dict[str, Any]:
    """
    Copy a CSV file to the landing zone and capture metadata.

    Args:
        storage: StorageManager instance
        source_path: Source CSV file path (local)
        partition_path: Target partition path (relative)
        entity: Entity name

    Returns:
        Dictionary with file metadata and copy status
    """
    # Get metadata before copying
    metadata = get_csv_metadata(source_path)

    # Target path preserves original filename
    target_path = f"{partition_path}/{source_path.name}"

    # Copy file using storage manager
    storage.write_file(source_path, target_path)

    # Log the copy
    full_target_path = storage.get_full_path(target_path)
    print(
        f"✓ {entity}: copied {metadata['rows']:,} rows, "
        f"{metadata['bytes']:,} bytes → {full_target_path}"
    )

    return {
        'entity': entity,
        'source_path': str(source_path),
        'target_path': full_target_path,
        'bytes': metadata['bytes'],
        'rows': metadata['rows'],
        'columns': metadata['columns'],
        'status': 'copied'
    }


def generate_manifest(
    run_date: str,
    source_dir: Path,
    landing_dir: str,
    file_records: List[Dict[str, Any]]
) -> Dict[str, Any]:
    """
    Generate run manifest JSON.

    Args:
        run_date: Run date in YYYY-MM-DD format
        source_dir: Source directory path (local)
        landing_dir: Landing directory full path (local or s3://)
        file_records: List of file metadata records

    Returns:
        Manifest dictionary
    """
    return {
        'run_date': run_date,
        'run_ts_utc': datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ'),
        'source_dir': str(source_dir),
        'landing_dir': landing_dir,
        'files': file_records,
        'status': 'success'
    }


def write_manifest(storage: StorageManager, manifest: Dict[str, Any], run_date: str) -> str:
    """
    Write manifest JSON to observability/runs directory.

    Args:
        storage: StorageManager instance
        manifest: Manifest dictionary
        run_date: Run date in YYYY-MM-DD format

    Returns:
        Full path to the written manifest file
    """
    # Build manifest path
    manifest_path = f"observability/runs/run_date={run_date}/ingestion_manifest.json"

    # For local storage, ensure directory exists
    if storage.target == 'local':
        Path(f"observability/runs/run_date={run_date}").mkdir(parents=True, exist_ok=True)

    # Write manifest using storage manager
    storage.write_json(manifest, manifest_path)

    return storage.get_full_path(manifest_path)


def validate_inputs(source_dir: Path) -> None:
    """
    Validate that source directory exists and contains CSV files.

    Args:
        source_dir: Source directory path

    Raises:
        FileNotFoundError: If source directory doesn't exist
        ValueError: If no CSV files found
    """
    if not source_dir.exists():
        raise FileNotFoundError(f"Source directory does not exist: {source_dir}")

    if not source_dir.is_dir():
        raise ValueError(f"Source path is not a directory: {source_dir}")

    csv_files = list(source_dir.glob('*.csv'))
    if not csv_files:
        raise ValueError(f"No CSV files found in source directory: {source_dir}")


def main():
    """Main ingestion workflow."""
    parser = argparse.ArgumentParser(
        description='Ingest raw CSV files to landing zone with date partitioning'
    )
    parser.add_argument(
        '--run-date',
        type=str,
        default=datetime.now().strftime('%Y-%m-%d'),
        help='Run date in YYYY-MM-DD format (default: today)'
    )
    parser.add_argument(
        '--source-dir',
        type=str,
        default='data/raw',
        help='Source directory containing raw CSV files (default: data/raw)'
    )
    parser.add_argument(
        '--landing-dir',
        type=str,
        default='data/raw_landing',
        help='Landing directory for partitioned data (default: data/raw_landing)'
    )
    parser.add_argument(
        '--overwrite',
        action='store_true',
        help='Overwrite existing partition if it exists'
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

    # Source is always local
    source_dir = Path(args.source_dir)
    landing_dir = args.landing_dir  # Keep as string for storage manager
    run_date = args.run_date

    print(f"Starting raw to landing ingestion for run_date={run_date}")
    print(f"Storage target: {args.target}")
    print(f"Source: {source_dir} (local)")
    if args.target == 's3':
        print(f"Landing: s3://{args.s3_bucket}/{args.s3_prefix}/{landing_dir}")
    else:
        print(f"Landing: {landing_dir}")
    print(f"Overwrite: {args.overwrite}")
    print("-" * 80)

    try:
        # Validate inputs (source is always local)
        validate_inputs(source_dir)

        # Find all CSV files
        csv_files = sorted(source_dir.glob('*.csv'))
        print(f"Found {len(csv_files)} CSV file(s) to ingest\n")

        # Process each CSV file
        file_records = []
        for csv_file in csv_files:
            entity = derive_entity_name(csv_file)

            # Create partition directory
            partition_path = ensure_partition_directory(
                storage, landing_dir, entity, run_date, args.overwrite
            )

            # Copy file and capture metadata
            file_record = copy_file_to_landing(storage, csv_file, partition_path, entity)
            file_records.append(file_record)

        print(f"\n{'-' * 80}")

        # Generate and write manifest
        landing_display = storage.get_full_path(landing_dir)
        manifest = generate_manifest(run_date, source_dir, landing_display, file_records)
        manifest_path = write_manifest(storage, manifest, run_date)

        print(f"✓ Manifest written to: {manifest_path}")
        print(f"✓ Successfully ingested {len(file_records)} file(s)")

        return 0

    except FileExistsError as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 1
    except (FileNotFoundError, ValueError) as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 1
    except Exception as e:
        print(f"UNEXPECTED ERROR: {e}", file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())
