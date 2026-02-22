"""
Metrics Store Module

Manages the DuckDB metrics store for pipeline observability.
Provides functions to initialize the database, create tables, and upsert metrics.
"""

import duckdb
from pathlib import Path
from typing import Dict, Any, Optional


class MetricsStore:
    """DuckDB-based metrics store for pipeline runs."""

    def __init__(self, db_path: str = "observability/metrics.duckdb"):
        """
        Initialize the metrics store.

        Args:
            db_path: Path to the DuckDB database file
        """
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._ensure_schema()

    def _ensure_schema(self):
        """Create the metrics table if it doesn't exist."""
        with duckdb.connect(str(self.db_path)) as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS pipeline_run_metrics (
                    run_date DATE PRIMARY KEY,

                    -- Ingestion metrics
                    ingestion_rows_orders INTEGER,
                    ingestion_rows_customers INTEGER,
                    ingestion_rows_products INTEGER,
                    ingestion_total_bytes INTEGER,
                    ingestion_status VARCHAR,

                    -- Validation metrics
                    validation_status VARCHAR,
                    validation_total_errors INTEGER,
                    validation_total_warnings INTEGER,

                    -- Silver transformation metrics
                    silver_input_rows_orders INTEGER,
                    silver_output_rows_orders INTEGER,
                    silver_quarantined_rows_orders INTEGER,
                    silver_duplicates_removed_orders INTEGER,

                    silver_input_rows_customers INTEGER,
                    silver_output_rows_customers INTEGER,
                    silver_quarantined_rows_customers INTEGER,

                    silver_input_rows_products INTEGER,
                    silver_output_rows_products INTEGER,
                    silver_quarantined_rows_products INTEGER,

                    silver_status VARCHAR,

                    -- dbt metrics
                    dbt_run_status VARCHAR,
                    dbt_test_status VARCHAR,
                    dbt_models_built INTEGER,
                    dbt_tests_passed INTEGER,

                    -- Overall pipeline
                    pipeline_status VARCHAR,
                    created_ts_utc TIMESTAMP,
                    updated_ts_utc TIMESTAMP
                )
            """
            )

    def upsert_metrics(self, metrics: Dict[str, Any]):
        """
        Upsert metrics for a run date.

        Args:
            metrics: Dictionary of metrics to store
        """
        with duckdb.connect(str(self.db_path)) as conn:
            # Check if record exists
            existing = conn.execute(
                "SELECT COUNT(*) FROM pipeline_run_metrics WHERE run_date = ?",
                [metrics["run_date"]],
            ).fetchone()[0]

            if existing > 0:
                # Update
                set_clause = ", ".join([f"{k} = ?" for k in metrics.keys() if k != "run_date"])
                values = [metrics[k] for k in metrics.keys() if k != "run_date"]
                values.append(metrics["run_date"])

                conn.execute(
                    f"UPDATE pipeline_run_metrics SET {set_clause} WHERE run_date = ?", values
                )
            else:
                # Insert
                columns = ", ".join(metrics.keys())
                placeholders = ", ".join(["?" for _ in metrics])

                conn.execute(
                    f"INSERT INTO pipeline_run_metrics ({columns}) VALUES ({placeholders})",
                    list(metrics.values()),
                )

    def get_metrics(self, run_date: str) -> Optional[Dict[str, Any]]:
        """
        Get metrics for a specific run date.

        Args:
            run_date: Run date in YYYY-MM-DD format

        Returns:
            Dictionary of metrics or None if not found
        """
        with duckdb.connect(str(self.db_path)) as conn:
            result = conn.execute(
                "SELECT * FROM pipeline_run_metrics WHERE run_date = ?", [run_date]
            ).fetchone()

            if result:
                columns = [desc[0] for desc in conn.description]
                return dict(zip(columns, result))
            return None

    def get_historical_metrics(self, end_date: str, lookback_days: int, metric_name: str) -> list:
        """
        Get historical values for a specific metric.

        Args:
            end_date: End date (exclusive)
            lookback_days: Number of days to look back
            metric_name: Name of the metric column

        Returns:
            List of metric values
        """
        with duckdb.connect(str(self.db_path)) as conn:
            result = conn.execute(
                f"""
                SELECT {metric_name}
                FROM pipeline_run_metrics
                WHERE run_date < CAST(? AS DATE)
                  AND run_date >= CAST(? AS DATE) - INTERVAL '{lookback_days} days'
                  AND {metric_name} IS NOT NULL
                ORDER BY run_date DESC
            """,
                [end_date, end_date],
            ).fetchall()

            return [row[0] for row in result]

    def get_all_metrics(self) -> list:
        """Get all metrics records."""
        with duckdb.connect(str(self.db_path)) as conn:
            results = conn.execute(
                "SELECT * FROM pipeline_run_metrics ORDER BY run_date DESC"
            ).fetchall()

            if results:
                columns = [desc[0] for desc in conn.description]
                return [dict(zip(columns, row)) for row in results]
            return []
