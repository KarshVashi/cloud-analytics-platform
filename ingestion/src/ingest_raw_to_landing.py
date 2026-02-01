#!/usr/bin/env python3
"""
Raw to Raw Landing Ingestion Script

Ingests CSV files from raw storage and writes them to a landing zone
with Hive-style date partitioning. Generates run manifest for observability.

Usage:
    python ingest_raw_to_landing.py --run-date 2026-02-01 --overwrite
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


def ensure_partition_directory(landing_dir: Path, entity: str, run_date: str, overwrite: bool) -> Path:
    """
    Create or validate partition directory for the entity and run date.

    Args:
        landing_dir: Base landing directory
        entity: Entity name
        run_date: Run date in YYYY-MM-DD format
        overwrite: Whether to overwrite existing partition

    Returns:
        Path to the partition directory

    Raises:
        FileExistsError: If partition exists and overwrite is False
    """
    partition_dir = landing_dir / entity / f"date={run_date}"

    if partition_dir.exists():
        if not overwrite:
            raise FileExistsError(
                f"Partition already exists: {partition_dir}\n"
                f"Use --overwrite flag to replace existing data."
            )
        else:
            print(f"Removing existing partition: {partition_dir}")
            shutil.rmtree(partition_dir)

    partition_dir.mkdir(parents=True, exist_ok=True)
    return partition_dir


def copy_file_to_landing(
    source_path: Path,
    partition_dir: Path,
    entity: str
) -> Dict[str, Any]:
    """
    Copy a CSV file to the landing zone and capture metadata.

    Args:
        source_path: Source CSV file path
        partition_dir: Target partition directory
        entity: Entity name

    Returns:
        Dictionary with file metadata and copy status
    """
    # Get metadata before copying
    metadata = get_csv_metadata(source_path)

    # Target path preserves original filename
    target_path = partition_dir / source_path.name

    # Copy file
    shutil.copy2(source_path, target_path)

    # Log the copy
    print(
        f"✓ {entity}: copied {metadata['rows']:,} rows, "
        f"{metadata['bytes']:,} bytes → {target_path}"
    )

    return {
        'entity': entity,
        'source_path': str(source_path),
        'target_path': str(target_path),
        'bytes': metadata['bytes'],
        'rows': metadata['rows'],
        'columns': metadata['columns'],
        'status': 'copied'
    }


def generate_manifest(
    run_date: str,
    source_dir: Path,
    landing_dir: Path,
    file_records: List[Dict[str, Any]]
) -> Dict[str, Any]:
    """
    Generate run manifest JSON.

    Args:
        run_date: Run date in YYYY-MM-DD format
        source_dir: Source directory path
        landing_dir: Landing directory path
        file_records: List of file metadata records

    Returns:
        Manifest dictionary
    """
    return {
        'run_date': run_date,
        'run_ts_utc': datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ'),
        'source_dir': str(source_dir),
        'landing_dir': str(landing_dir),
        'files': file_records,
        'status': 'success'
    }


def write_manifest(manifest: Dict[str, Any], run_date: str) -> Path:
    """
    Write manifest JSON to observability/runs directory.

    Args:
        manifest: Manifest dictionary
        run_date: Run date in YYYY-MM-DD format

    Returns:
        Path to the written manifest file
    """
    # Create observability directory structure
    observability_dir = Path('observability/runs') / f"run_date={run_date}"
    observability_dir.mkdir(parents=True, exist_ok=True)

    # Write manifest
    manifest_path = observability_dir / 'ingestion_manifest.json'
    with open(manifest_path, 'w', encoding='utf-8') as f:
        json.dump(manifest, f, indent=2)

    return manifest_path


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

    args = parser.parse_args()

    # Convert to Path objects
    source_dir = Path(args.source_dir)
    landing_dir = Path(args.landing_dir)
    run_date = args.run_date

    print(f"Starting raw to landing ingestion for run_date={run_date}")
    print(f"Source: {source_dir}")
    print(f"Landing: {landing_dir}")
    print(f"Overwrite: {args.overwrite}")
    print("-" * 80)

    try:
        # Validate inputs
        validate_inputs(source_dir)

        # Find all CSV files
        csv_files = sorted(source_dir.glob('*.csv'))
        print(f"Found {len(csv_files)} CSV file(s) to ingest\n")

        # Process each CSV file
        file_records = []
        for csv_file in csv_files:
            entity = derive_entity_name(csv_file)

            # Create partition directory
            partition_dir = ensure_partition_directory(
                landing_dir, entity, run_date, args.overwrite
            )

            # Copy file and capture metadata
            file_record = copy_file_to_landing(csv_file, partition_dir, entity)
            file_records.append(file_record)

        print(f"\n{'-' * 80}")

        # Generate and write manifest
        manifest = generate_manifest(run_date, source_dir, landing_dir, file_records)
        manifest_path = write_manifest(manifest, run_date)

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
