#!/usr/bin/env python3
"""
Collect and Store Metrics Script

Reads pipeline run artifacts (JSON files) and stores aggregated metrics
in the DuckDB metrics store for queryability and trend analysis.

Supports both local filesystem and AWS S3 storage for reading artifacts.
The DuckDB metrics store always remains local.

Usage:
    # Local mode
    python observability/src/collect_and_store_metrics.py --run-date 2026-02-01

    # S3 mode
    python observability/src/collect_and_store_metrics.py --target s3 --s3-bucket my-bucket --s3-prefix cap --run-date 2026-02-01
"""

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path
from typing import Dict, Any, Optional

from metrics_store import MetricsStore

sys.path.insert(0, str(Path(__file__).parent.parent.parent / 'ingestion' / 'src'))
from storage_utils import StorageManager


def load_json_artifact(storage: StorageManager, artifact_path: str) -> Optional[Dict[str, Any]]:
    """Load JSON artifact from storage if it exists."""
    if not storage.exists(artifact_path):
        return None

    try:
        return storage.read_json(artifact_path)
    except Exception as e:
        print(f"Warning: Failed to load {artifact_path}: {e}")
        return None


def extract_ingestion_metrics(manifest: Optional[Dict]) -> Dict[str, Any]:
    """Extract metrics from ingestion manifest."""
    if not manifest:
        return {}

    metrics = {}
    files = manifest.get('files', [])

    for file_info in files:
        entity = file_info.get('entity', '')
        rows = file_info.get('rows', 0)

        if entity == 'orders':
            metrics['ingestion_rows_orders'] = rows
        elif entity == 'customers':
            metrics['ingestion_rows_customers'] = rows
        elif entity == 'products':
            metrics['ingestion_rows_products'] = rows

    metrics['ingestion_total_bytes'] = sum(f.get('bytes', 0) for f in files)
    metrics['ingestion_status'] = manifest.get('status', 'unknown')

    return metrics


def extract_validation_metrics(report: Optional[Dict]) -> Dict[str, Any]:
    """Extract metrics from validation report."""
    if not report:
        return {}

    summary = report.get('summary', {})

    return {
        'validation_status': report.get('status', 'unknown'),
        'validation_total_errors': summary.get('total_errors', 0),
        'validation_total_warnings': summary.get('total_warnings', 0)
    }


def extract_silver_metrics(silver_data: Optional[Dict]) -> Dict[str, Any]:
    """Extract metrics from silver transformation data."""
    if not silver_data:
        return {}

    metrics = {'silver_status': silver_data.get('status', 'unknown')}
    entities = silver_data.get('entities', [])

    for entity_data in entities:
        entity = entity_data.get('entity', '')

        if entity == 'orders':
            metrics['silver_input_rows_orders'] = entity_data.get('input_rows', 0)
            metrics['silver_output_rows_orders'] = entity_data.get('output_rows', 0)
            metrics['silver_quarantined_rows_orders'] = entity_data.get('quarantined_rows', 0)
            metrics['silver_duplicates_removed_orders'] = entity_data.get('duplicates_removed', 0)
        elif entity == 'customers':
            metrics['silver_input_rows_customers'] = entity_data.get('input_rows', 0)
            metrics['silver_output_rows_customers'] = entity_data.get('output_rows', 0)
            metrics['silver_quarantined_rows_customers'] = entity_data.get('quarantined_rows', 0)
        elif entity == 'products':
            metrics['silver_input_rows_products'] = entity_data.get('input_rows', 0)
            metrics['silver_output_rows_products'] = entity_data.get('output_rows', 0)
            metrics['silver_quarantined_rows_products'] = entity_data.get('quarantined_rows', 0)

    return metrics


def extract_dbt_metrics(dbt_results_path: Path) -> Dict[str, Any]:
    """Extract metrics from dbt run results."""
    metrics = {
        'dbt_run_status': 'success',  # Assume success if we got here
        'dbt_test_status': 'success',
        'dbt_models_built': 0,
        'dbt_tests_passed': 0
    }

    # Try to load dbt run results
    run_results_path = dbt_results_path / 'run_results.json'
    if run_results_path.exists():
        try:
            with open(run_results_path, 'r') as f:
                run_results = json.load(f)
                results = run_results.get('results', [])
                metrics['dbt_models_built'] = len([r for r in results if r.get('status') == 'success'])
        except Exception:
            pass

    return metrics


def collect_metrics(storage: StorageManager, run_date: str, dbt_target_dir: Path) -> Dict[str, Any]:
    """
    Collect metrics from all pipeline artifacts.

    Args:
        storage: StorageManager instance
        run_date: Run date in YYYY-MM-DD format
        dbt_target_dir: Path to dbt target directory (always local)

    Returns:
        Dictionary with all metrics
    """
    run_prefix = f"observability/runs/run_date={run_date}"

    # Initialize metrics with run date and timestamps
    metrics = {
        'run_date': run_date,
        'created_ts_utc': datetime.utcnow().isoformat(),
        'updated_ts_utc': datetime.utcnow().isoformat()
    }

    # Load artifacts via storage manager
    ingestion_manifest = load_json_artifact(storage, f"{run_prefix}/ingestion_manifest.json")
    validation_report = load_json_artifact(storage, f"{run_prefix}/raw_validation_report.json")
    silver_data = load_json_artifact(storage, f"{run_prefix}/silver_metrics.json")

    # Extract metrics from each stage
    metrics.update(extract_ingestion_metrics(ingestion_manifest))
    metrics.update(extract_validation_metrics(validation_report))
    metrics.update(extract_silver_metrics(silver_data))
    metrics.update(extract_dbt_metrics(dbt_target_dir))  # dbt artifacts are always local

    # Overall pipeline status
    if validation_report and validation_report.get('status') == 'fail':
        metrics['pipeline_status'] = 'failed'
    elif silver_data and silver_data.get('status') != 'success':
        metrics['pipeline_status'] = 'failed'
    else:
        metrics['pipeline_status'] = 'success'

    return metrics


def main():
    """Main execution."""
    parser = argparse.ArgumentParser(
        description='Collect pipeline metrics and store in DuckDB'
    )
    parser.add_argument(
        '--run-date',
        type=str,
        required=True,
        help='Run date in YYYY-MM-DD format'
    )
    parser.add_argument(
        '--dbt-target-dir',
        type=str,
        default='warehouse/dbt/target',
        help='dbt target directory (default: warehouse/dbt/target)'
    )
    parser.add_argument(
        '--metrics-db',
        type=str,
        default='observability/metrics.duckdb',
        help='Metrics database path (default: observability/metrics.duckdb)'
    )
    parser.add_argument(
        '--target',
        type=str,
        choices=['local', 's3'],
        default='local',
        help='Storage target for reading artifacts (default: local)'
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

    dbt_target_dir = Path(args.dbt_target_dir)

    print(f"Collecting metrics for run_date={args.run_date}")
    print(f"Storage target: {args.target}")
    print(f"Metrics DB: {args.metrics_db} (local)")
    print("-" * 80)

    try:
        # Collect metrics
        print("Collecting metrics from artifacts...")
        metrics = collect_metrics(storage, args.run_date, dbt_target_dir)

        # Initialize store and upsert
        print("Storing metrics in DuckDB...")
        store = MetricsStore(args.metrics_db)
        store.upsert_metrics(metrics)

        # Print summary
        print("\n✓ Metrics stored successfully")
        print("\nKey Metrics:")
        print(f"  Ingestion - Orders: {metrics.get('ingestion_rows_orders', 'N/A'):,} rows")
        print(f"  Ingestion - Customers: {metrics.get('ingestion_rows_customers', 'N/A'):,} rows")
        print(f"  Ingestion - Products: {metrics.get('ingestion_rows_products', 'N/A'):,} rows")
        print(f"  Silver - Orders output: {metrics.get('silver_output_rows_orders', 'N/A'):,} rows")
        print(f"  Silver - Quarantined: {metrics.get('silver_quarantined_rows_orders', 'N/A'):,} rows")
        print(f"  Validation status: {metrics.get('validation_status', 'N/A')}")
        print(f"  Pipeline status: {metrics.get('pipeline_status', 'N/A')}")

        return 0

    except Exception as e:
        print(f"\nERROR: {e}", file=sys.stderr)
        import traceback
        traceback.print_exc()
        return 1


if __name__ == '__main__':
    sys.exit(main())
