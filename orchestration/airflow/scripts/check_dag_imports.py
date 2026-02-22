"""
Verify that all Airflow DAG files can be imported without errors.

Used in CI to catch import-time issues (missing dependencies, syntax errors,
bad module-level code) before they surface in the Airflow scheduler.

Usage:
    python orchestration/airflow/scripts/check_dag_imports.py
"""

import sys
from pathlib import Path

# Repo root is 4 levels up from this script
repo_root = Path(__file__).resolve().parents[3]
dags_dir = repo_root / "orchestration" / "airflow" / "dags"

sys.path.insert(0, str(repo_root))
sys.path.insert(0, str(dags_dir))

DAGS = [
    "cloud_analytics_platform_daily",
]

failed = []
for dag_module in DAGS:
    try:
        __import__(dag_module)
        print(f"OK  {dag_module}")
    except Exception as exc:
        print(f"FAIL {dag_module}: {type(exc).__name__}: {exc}")
        failed.append(dag_module)

if failed:
    print(f"\n{len(failed)} DAG(s) failed import check: {', '.join(failed)}")
    sys.exit(1)

print(f"\nAll {len(DAGS)} DAG(s) imported successfully.")
