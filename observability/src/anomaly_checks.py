#!/usr/bin/env python3
"""
Anomaly Checks Script

Performs automated checks for data quality anomalies:
- Freshness: ensure expected partitions exist
- Volume: detect significant deviations from historical baseline
- Quarantine rate: alert on high rejection rates

Supports both local filesystem and AWS S3 storage.

Usage:
    # Local mode
    python observability/src/anomaly_checks.py --run-date 2026-02-01 --lookback-days 7

    # S3 mode
    python observability/src/anomaly_checks.py --target s3 --s3-bucket my-bucket --s3-prefix cap --run-date 2026-02-01
"""

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path
from typing import Dict, Any, List, Optional
from statistics import median

from metrics_store import MetricsStore

sys.path.insert(0, str(Path(__file__).parent.parent.parent / 'ingestion' / 'src'))
from storage_utils import StorageManager


class AnomalyCheck:
    """Result of an anomaly check."""

    def __init__(self, name: str, status: str, message: str, details: Optional[Dict] = None):
        self.name = name
        self.status = status  # 'pass', 'warn', 'fail'
        self.message = message
        self.details = details or {}

    def to_dict(self) -> Dict[str, Any]:
        return {
            'name': self.name,
            'status': self.status,
            'message': self.message,
            **self.details
        }


def check_freshness_orders_silver(storage: StorageManager, run_date: str, silver_dir: str) -> AnomalyCheck:
    """Check if silver orders partition exists for run_date."""
    partition_path = f"{silver_dir}/orders/date={run_date}"
    files = storage.list_files(partition_path)
    parquet_files = [f for f in files if f.endswith('.parquet')]

    if parquet_files:
        return AnomalyCheck(
            'freshness_orders_silver',
            'pass',
            f'Silver orders partition exists for {run_date}'
        )
    else:
        return AnomalyCheck(
            'freshness_orders_silver',
            'fail',
            f'Silver orders partition missing or empty for {run_date}',
            {'partition_path': storage.get_full_path(partition_path)}
        )


def check_freshness_landing(storage: StorageManager, run_date: str, landing_dir: str) -> AnomalyCheck:
    """Check if raw landing partition exists for run_date."""
    partition_path = f"{landing_dir}/orders/date={run_date}"
    files = storage.list_files(partition_path)
    csv_files = [f for f in files if f.endswith('.csv')]

    if csv_files:
        return AnomalyCheck(
            'freshness_orders_landing',
            'pass',
            f'Landing orders partition exists for {run_date}'
        )
    else:
        return AnomalyCheck(
            'freshness_orders_landing',
            'fail',
            f'Landing orders partition missing or empty for {run_date}',
            {'partition_path': storage.get_full_path(partition_path)}
        )


def check_volume_anomaly(
    run_date: str,
    store: MetricsStore,
    lookback_days: int,
    threshold: float
) -> AnomalyCheck:
    """
    Check for volume anomalies in orders count.

    Args:
        run_date: Current run date
        store: Metrics store
        lookback_days: Days to look back for baseline
        threshold: Percent threshold (e.g., 0.50 for ±50%)
    """
    # Get current metrics
    current_metrics = store.get_metrics(run_date)

    if not current_metrics:
        return AnomalyCheck(
            'volume_orders',
            'warn',
            f'No metrics found for {run_date} to perform volume check'
        )

    current_orders = current_metrics.get('silver_output_rows_orders')

    if current_orders is None:
        return AnomalyCheck(
            'volume_orders',
            'warn',
            'Orders count not available in metrics'
        )

    # Get historical baseline
    historical_values = store.get_historical_metrics(
        run_date,
        lookback_days,
        'silver_output_rows_orders'
    )

    if len(historical_values) < 3:
        return AnomalyCheck(
            'volume_orders',
            'pass',
            f'Insufficient historical data ({len(historical_values)} days) for volume check',
            {'current_orders': current_orders}
        )

    # Calculate baseline (median)
    baseline = median(historical_values)
    lower_bound = baseline * (1 - threshold)
    upper_bound = baseline * (1 + threshold)

    # Check bounds
    if current_orders < lower_bound:
        return AnomalyCheck(
            'volume_orders',
            'fail',
            f'Orders count {current_orders:,} below lower bound {int(lower_bound):,} (baseline: {int(baseline):,})',
            {
                'current_orders': current_orders,
                'baseline': int(baseline),
                'lower_bound': int(lower_bound),
                'upper_bound': int(upper_bound),
                'historical_values': historical_values
            }
        )
    elif current_orders > upper_bound:
        return AnomalyCheck(
            'volume_orders',
            'fail',
            f'Orders count {current_orders:,} above upper bound {int(upper_bound):,} (baseline: {int(baseline):,})',
            {
                'current_orders': current_orders,
                'baseline': int(baseline),
                'lower_bound': int(lower_bound),
                'upper_bound': int(upper_bound),
                'historical_values': historical_values
            }
        )
    else:
        return AnomalyCheck(
            'volume_orders',
            'pass',
            f'Orders count {current_orders:,} within expected range [{int(lower_bound):,}, {int(upper_bound):,}]',
            {
                'current_orders': current_orders,
                'baseline': int(baseline),
                'lower_bound': int(lower_bound),
                'upper_bound': int(upper_bound)
            }
        )


def check_quarantine_rate(run_date: str, store: MetricsStore) -> AnomalyCheck:
    """Check quarantine rate for orders."""
    metrics = store.get_metrics(run_date)

    if not metrics:
        return AnomalyCheck(
            'quarantine_rate_orders',
            'warn',
            f'No metrics found for {run_date}'
        )

    input_rows = metrics.get('silver_input_rows_orders', 0)
    quarantined_rows = metrics.get('silver_quarantined_rows_orders', 0)

    if input_rows == 0:
        return AnomalyCheck(
            'quarantine_rate_orders',
            'warn',
            'No input rows to calculate quarantine rate'
        )

    quarantine_rate = quarantined_rows / input_rows

    if quarantine_rate > 0.10:  # 10%
        return AnomalyCheck(
            'quarantine_rate_orders',
            'fail',
            f'Quarantine rate {quarantine_rate:.1%} exceeds 10% threshold',
            {
                'input_rows': input_rows,
                'quarantined_rows': quarantined_rows,
                'quarantine_rate': round(quarantine_rate, 4)
            }
        )
    elif quarantine_rate > 0.02:  # 2%
        return AnomalyCheck(
            'quarantine_rate_orders',
            'warn',
            f'Quarantine rate {quarantine_rate:.1%} above 2% warning threshold',
            {
                'input_rows': input_rows,
                'quarantined_rows': quarantined_rows,
                'quarantine_rate': round(quarantine_rate, 4)
            }
        )
    else:
        return AnomalyCheck(
            'quarantine_rate_orders',
            'pass',
            f'Quarantine rate {quarantine_rate:.1%} is acceptable',
            {
                'input_rows': input_rows,
                'quarantined_rows': quarantined_rows,
                'quarantine_rate': round(quarantine_rate, 4)
            }
        )


def run_all_checks(
    storage: StorageManager,
    run_date: str,
    landing_dir: str,
    silver_dir: str,
    store: MetricsStore,
    lookback_days: int,
    volume_threshold: float
) -> List[AnomalyCheck]:
    """Run all anomaly checks."""
    checks = []

    # Freshness checks
    checks.append(check_freshness_landing(storage, run_date, landing_dir))
    checks.append(check_freshness_orders_silver(storage, run_date, silver_dir))

    # Volume anomaly
    checks.append(check_volume_anomaly(run_date, store, lookback_days, volume_threshold))

    # Quarantine rate
    checks.append(check_quarantine_rate(run_date, store))

    return checks


def generate_report(run_date: str, checks: List[AnomalyCheck]) -> Dict[str, Any]:
    """Generate anomaly report."""
    failures = sum(1 for c in checks if c.status == 'fail')
    warnings = sum(1 for c in checks if c.status == 'warn')

    overall_status = 'fail' if failures > 0 else ('warn' if warnings > 0 else 'pass')

    return {
        'run_date': run_date,
        'run_ts_utc': datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ'),
        'status': overall_status,
        'checks': [c.to_dict() for c in checks],
        'summary': {
            'total_checks': len(checks),
            'failures': failures,
            'warnings': warnings,
            'passes': sum(1 for c in checks if c.status == 'pass')
        }
    }


def write_report(storage: StorageManager, report: Dict[str, Any], run_date: str) -> str:
    """Write anomaly report using storage manager."""
    report_path = f"observability/runs/run_date={run_date}/anomaly_report.json"

    if storage.target == 'local':
        Path(f"observability/runs/run_date={run_date}").mkdir(parents=True, exist_ok=True)

    storage.write_json(report, report_path)

    return storage.get_full_path(report_path)


def main():
    """Main execution."""
    parser = argparse.ArgumentParser(
        description='Run anomaly checks on pipeline data'
    )
    parser.add_argument(
        '--run-date',
        type=str,
        required=True,
        help='Run date in YYYY-MM-DD format'
    )
    parser.add_argument(
        '--lookback-days',
        type=int,
        default=7,
        help='Days to look back for baseline (default: 7)'
    )
    parser.add_argument(
        '--volume-threshold',
        type=float,
        default=0.50,
        help='Volume anomaly threshold as decimal (default: 0.50 for ±50%%)'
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
        help='Silver directory (default: data/silver)'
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

    print(f"Running anomaly checks for run_date={args.run_date}")
    print(f"Storage target: {args.target}")
    print(f"Lookback days: {args.lookback_days}")
    print(f"Volume threshold: ±{args.volume_threshold * 100:.0f}%")
    print("-" * 80)

    try:
        # Initialize metrics store (always local)
        store = MetricsStore(args.metrics_db)

        # Run all checks
        print("Running anomaly checks...")
        checks = run_all_checks(
            storage,
            args.run_date,
            args.landing_dir,
            args.silver_dir,
            store,
            args.lookback_days,
            args.volume_threshold
        )

        # Generate and write report
        report = generate_report(args.run_date, checks)
        report_path = write_report(storage, report, args.run_date)

        # Print results
        print(f"\n{'=' * 80}")
        print("ANOMALY CHECK RESULTS")
        print('=' * 80)

        for check in checks:
            status_symbol = {
                'pass': '✓',
                'warn': '⚠',
                'fail': '✗'
            }.get(check.status, '?')

            print(f"{status_symbol} [{check.status.upper():4s}] {check.name}")
            print(f"  {check.message}")

        print(f"\n{'=' * 80}")
        print(f"Summary: {report['summary']['passes']} passed, "
              f"{report['summary']['warnings']} warnings, "
              f"{report['summary']['failures']} failures")
        print(f"Overall status: {report['status'].upper()}")
        print(f"Report written to: {report_path}")
        print('=' * 80)

        # Exit code based on status
        if report['status'] == 'fail':
            print("\n✗ Anomaly checks FAILED")
            return 2
        elif report['status'] == 'warn':
            print("\n⚠ Anomaly checks completed with WARNINGS")
            return 0
        else:
            print("\n✓ Anomaly checks PASSED")
            return 0

    except Exception as e:
        print(f"\nERROR: {e}", file=sys.stderr)
        import traceback
        traceback.print_exc()
        return 1


if __name__ == '__main__':
    sys.exit(main())
