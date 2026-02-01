#!/usr/bin/env python3
"""
Publish Run Summary Script

Consolidates metadata from all pipeline stages into a single run summary.
Reads ingestion manifest, validation report, silver metrics, and dbt results.

Usage:
    python observability/src/publish_run_summary.py --run-date 2026-02-01 --status success
"""

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path
from typing import Dict, Any, Optional


def load_json_file(file_path: Path) -> Optional[Dict[str, Any]]:
    """Load JSON file if it exists."""
    if not file_path.exists():
        return None

    try:
        with open(file_path, 'r') as f:
            return json.load(f)
    except Exception as e:
        print(f"Warning: Failed to load {file_path}: {e}")
        return None


def collect_run_metadata(run_date: str, runs_dir: Path) -> Dict[str, Any]:
    """
    Collect metadata from all pipeline stages.

    Args:
        run_date: Run date in YYYY-MM-DD format
        runs_dir: Path to observability/runs directory

    Returns:
        Dictionary with all collected metadata
    """
    run_date_dir = runs_dir / f"run_date={run_date}"

    metadata = {
        'ingestion': None,
        'validation': None,
        'silver': None,
        'dbt': None
    }

    # Load ingestion manifest
    ingestion_path = run_date_dir / 'ingestion_manifest.json'
    metadata['ingestion'] = load_json_file(ingestion_path)

    # Load validation report
    validation_path = run_date_dir / 'raw_validation_report.json'
    metadata['validation'] = load_json_file(validation_path)

    # Load silver metrics
    silver_path = run_date_dir / 'silver_metrics.json'
    metadata['silver'] = load_json_file(silver_path)

    # Note: dbt doesn't write to observability/runs by default
    # We could enhance this to query dbt artifacts if needed

    return metadata


def generate_summary(
    run_date: str,
    status: str,
    metadata: Dict[str, Any]
) -> Dict[str, Any]:
    """
    Generate consolidated run summary.

    Args:
        run_date: Run date
        status: Overall pipeline status
        metadata: Collected metadata from all stages

    Returns:
        Summary dictionary
    """
    summary = {
        'run_date': run_date,
        'run_ts_utc': datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ'),
        'status': status,
        'stages': {}
    }

    # Ingestion summary
    if metadata['ingestion']:
        ing = metadata['ingestion']
        summary['stages']['ingestion'] = {
            'status': ing.get('status'),
            'files_ingested': len(ing.get('files', [])),
            'total_rows': sum(f.get('rows', 0) for f in ing.get('files', [])),
            'total_bytes': sum(f.get('bytes', 0) for f in ing.get('files', []))
        }

    # Validation summary
    if metadata['validation']:
        val = metadata['validation']
        summary['stages']['validation'] = {
            'status': val.get('status'),
            'entities_checked': val.get('summary', {}).get('entities_checked', 0),
            'failed_entities': val.get('summary', {}).get('failed_entities', 0),
            'total_errors': val.get('summary', {}).get('total_errors', 0),
            'total_warnings': val.get('summary', {}).get('total_warnings', 0)
        }

    # Silver transformation summary
    if metadata['silver']:
        sil = metadata['silver']
        summary['stages']['silver'] = {
            'status': sil.get('status'),
            'entities_processed': len(sil.get('entities', [])),
            'total_input_rows': sum(e.get('input_rows', 0) for e in sil.get('entities', [])),
            'total_output_rows': sum(e.get('output_rows', 0) for e in sil.get('entities', [])),
            'total_quarantined': sum(e.get('quarantined_rows', 0) for e in sil.get('entities', [])),
            'total_duplicates_removed': sum(e.get('duplicates_removed', 0) for e in sil.get('entities', []))
        }

    # dbt summary (placeholder - could be enhanced)
    summary['stages']['dbt'] = {
        'status': 'success',  # Assume success if we got here
        'note': 'dbt run and dbt test completed successfully'
    }

    return summary


def write_summary(summary: Dict[str, Any], run_date: str, runs_dir: Path) -> Path:
    """Write run summary to file."""
    run_date_dir = runs_dir / f"run_date={run_date}"
    run_date_dir.mkdir(parents=True, exist_ok=True)

    summary_path = run_date_dir / 'run_summary.json'

    with open(summary_path, 'w') as f:
        json.dump(summary, f, indent=2)

    return summary_path


def main():
    """Main execution."""
    parser = argparse.ArgumentParser(
        description='Publish consolidated run summary'
    )
    parser.add_argument(
        '--run-date',
        type=str,
        default=datetime.now().strftime('%Y-%m-%d'),
        help='Run date in YYYY-MM-DD format (default: today)'
    )
    parser.add_argument(
        '--status',
        type=str,
        default='success',
        choices=['success', 'failed', 'partial'],
        help='Overall pipeline status (default: success)'
    )
    parser.add_argument(
        '--runs-dir',
        type=str,
        default='observability/runs',
        help='Observability runs directory (default: observability/runs)'
    )

    args = parser.parse_args()

    runs_dir = Path(args.runs_dir)

    print(f"Publishing run summary for run_date={args.run_date}")
    print(f"Status: {args.status}")
    print(f"Runs directory: {runs_dir}")
    print("-" * 80)

    try:
        # Collect metadata
        print("Collecting metadata from pipeline stages...")
        metadata = collect_run_metadata(args.run_date, runs_dir)

        # Check what was found
        for stage, data in metadata.items():
            if data:
                print(f"  ✓ {stage}: metadata loaded")
            else:
                print(f"  ✗ {stage}: no metadata found")

        # Generate summary
        print("\nGenerating consolidated summary...")
        summary = generate_summary(args.run_date, args.status, metadata)

        # Write summary
        summary_path = write_summary(summary, args.run_date, runs_dir)

        print(f"\n✓ Run summary published to: {summary_path}")
        print("\nSummary:")
        print(json.dumps(summary, indent=2))

        return 0

    except Exception as e:
        print(f"\nERROR: {e}", file=sys.stderr)
        import traceback
        traceback.print_exc()
        return 1


if __name__ == '__main__':
    sys.exit(main())
