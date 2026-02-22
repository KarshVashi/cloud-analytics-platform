#!/usr/bin/env python3
"""
Raw Landing Validation Script

Validates CSV files in the raw landing zone against schema and data quality rules.
Generates a JSON report and returns non-zero exit code on validation failure.

Supports both local filesystem and AWS S3 storage.

Usage:
    # Local mode
    python validate_raw_landing.py --run-date 2026-02-01

    # S3 mode
    python validate_raw_landing.py --target s3 --s3-bucket my-bucket --s3-prefix cap --run-date 2026-02-01
"""

import argparse
import csv
import re
import sys
import tempfile
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Any, Tuple

from storage_utils import StorageManager


# Schema definitions
REQUIRED_SCHEMAS = {
    "customers": {
        "required_columns": [
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "country",
            "signup_date",
        ],
        "primary_key": "customer_id",
        "constraints": {"signup_date": "date", "email": "email_format"},
        "allowed_values": {"country": ["UK", "US", "IN", "DE", "FR"]},
    },
    "products": {
        "required_columns": ["product_id", "product_name", "category", "price"],
        "primary_key": "product_id",
        "constraints": {"price": "numeric_gte_zero"},
    },
    "orders": {
        "required_columns": [
            "order_id",
            "customer_id",
            "product_id",
            "quantity",
            "order_timestamp",
        ],
        "primary_key": "order_id",
        "constraints": {"quantity": "integer_gt_zero", "order_timestamp": "timestamp"},
    },
}


class ValidationResult:
    """Container for validation check results."""

    def __init__(self, status: str, message: str = "", details: Any = None):
        self.status = status  # 'pass', 'fail', 'warning'
        self.message = message
        self.details = details or {}

    def to_dict(self) -> Dict[str, Any]:
        result = {"status": self.status}
        if self.message:
            result["message"] = self.message
        if self.details:
            result.update(self.details)
        return result


def check_file_exists(file_path: Path) -> ValidationResult:
    """Check if file exists."""
    if file_path.exists():
        return ValidationResult("pass")
    return ValidationResult("fail", f"File not found: {file_path}")


def check_non_empty(file_path: Path) -> Tuple[ValidationResult, int, List[str]]:
    """
    Check if file has header and at least one data row.

    Returns:
        Tuple of (ValidationResult, row_count, column_names)
    """
    try:
        with open(file_path, "r", encoding="utf-8") as f:
            reader = csv.reader(f)
            try:
                header = next(reader)
            except StopIteration:
                return ValidationResult("fail", "File is empty (no header)"), 0, []

            row_count = sum(1 for _ in reader)

        if row_count == 0:
            return ValidationResult("fail", "File has no data rows (header only)"), 0, header

        return ValidationResult("pass"), row_count, header

    except Exception as e:
        return ValidationResult("fail", f"Failed to read file: {e}"), 0, []


def check_required_columns(
    columns_present: List[str], required_columns: List[str]
) -> ValidationResult:
    """Check if all required columns are present."""
    missing = [col for col in required_columns if col not in columns_present]

    if missing:
        return ValidationResult(
            "fail", f"Missing required columns: {missing}", {"missing": missing}
        )
    return ValidationResult("pass", details={"missing": []})


def check_primary_key_unique(
    file_path: Path, pk_column: str, columns: List[str]
) -> ValidationResult:
    """Check if primary key values are unique."""
    try:
        with open(file_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)

            # Check if PK column exists
            if pk_column not in columns:
                return ValidationResult("fail", f"Primary key column '{pk_column}' not found")

            # Collect all PK values
            pk_values = []
            for row in reader:
                pk_values.append(row[pk_column])

        # Find duplicates
        pk_counts = Counter(pk_values)
        duplicates = {pk: count for pk, count in pk_counts.items() if count > 1}

        if duplicates:
            # Sample first 20 duplicate keys
            duplicate_sample = list(duplicates.keys())[:20]
            return ValidationResult(
                "fail",
                f"Found {len(duplicates)} duplicate primary key values",
                {"duplicate_count": len(duplicates), "duplicate_keys_sample": duplicate_sample},
            )

        return ValidationResult("pass", details={"duplicate_keys_sample": []})

    except Exception as e:
        return ValidationResult("fail", f"Failed to check uniqueness: {e}")


def validate_numeric_gte_zero(value: str) -> bool:
    """Validate that value is numeric and >= 0."""
    try:
        return float(value) >= 0
    except (ValueError, TypeError):
        return False


def validate_integer_gt_zero(value: str) -> bool:
    """Validate that value is an integer and > 0."""
    try:
        int_val = int(value)
        # Check it's actually an integer (not a float)
        return str(int_val) == value.strip() and int_val > 0
    except (ValueError, TypeError):
        return False


def validate_timestamp(value: str) -> bool:
    """Validate timestamp format YYYY-MM-DD HH:MM:SS."""
    try:
        datetime.strptime(value.strip(), "%Y-%m-%d %H:%M:%S")
        return True
    except (ValueError, TypeError):
        return False


def validate_date(value: str) -> bool:
    """Validate date format YYYY-MM-DD."""
    try:
        datetime.strptime(value.strip(), "%Y-%m-%d")
        return True
    except (ValueError, TypeError):
        return False


def validate_email_format(value: str) -> bool:
    """Simple email format validation."""
    pattern = r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$"
    return bool(re.match(pattern, value.strip()))


def check_constraints(
    file_path: Path, columns: List[str], constraints: Dict[str, str]
) -> Tuple[ValidationResult, List[Dict]]:
    """
    Check data constraints (types, ranges, formats).

    Returns:
        Tuple of (ValidationResult, list of warnings for optional checks)
    """
    validators = {
        "numeric_gte_zero": validate_numeric_gte_zero,
        "integer_gt_zero": validate_integer_gt_zero,
        "timestamp": validate_timestamp,
        "date": validate_date,
        "email_format": validate_email_format,
    }

    violations = {}
    warnings = []

    try:
        with open(file_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)

            for row_num, row in enumerate(reader, start=2):  # Start at 2 (1 is header)
                for column, constraint_type in constraints.items():
                    if column not in columns:
                        continue

                    value = row[column]
                    validator = validators.get(constraint_type)

                    if not validator:
                        continue

                    if not validator(value):
                        # Email format is a warning, not a hard failure
                        if constraint_type == "email_format":
                            if column not in violations:
                                violations[column] = []
                            if len(violations[column]) < 10:  # Cap samples
                                violations[column].append(
                                    {
                                        "row": row_num,
                                        "value": value,
                                        "reason": "invalid_email_format",
                                    }
                                )
                        else:
                            # Hard constraint violation
                            if column not in violations:
                                violations[column] = []
                            if len(violations[column]) < 10:  # Cap samples
                                violations[column].append(
                                    {
                                        "row": row_num,
                                        "value": value,
                                        "reason": f"failed_{constraint_type}",
                                    }
                                )

        # Separate email warnings from hard failures
        email_violations = violations.pop("email", None)
        if email_violations:
            warnings.append(
                {
                    "check": "email_format",
                    "message": f"Invalid email count: {len(email_violations)}",
                    "sample": email_violations[:5],
                }
            )

        if violations:
            violation_summary = {col: len(vals) for col, vals in violations.items()}
            return (
                ValidationResult(
                    "fail",
                    f"Constraint violations found: {violation_summary}",
                    {"violations": violations},
                ),
                warnings,
            )

        return ValidationResult("pass", details={"violations": {}}), warnings

    except Exception as e:
        return ValidationResult("fail", f"Failed to check constraints: {e}"), warnings


def check_allowed_values(
    file_path: Path, columns: List[str], allowed_values: Dict[str, List[str]]
) -> List[Dict]:
    """
    Check if column values are in allowed set (warning only).

    Returns:
        List of warnings
    """
    warnings = []

    try:
        with open(file_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)

            invalid_counts = {}

            for row in reader:
                for column, allowed in allowed_values.items():
                    if column not in columns:
                        continue

                    value = row[column]
                    if value not in allowed:
                        if column not in invalid_counts:
                            invalid_counts[column] = 0
                        invalid_counts[column] += 1

            for column, count in invalid_counts.items():
                warnings.append(
                    {
                        "check": "allowed_values",
                        "message": f"{column}: {count} values not in allowed set {allowed_values[column]}",
                    }
                )

    except Exception as e:
        warnings.append(
            {"check": "allowed_values", "message": f"Failed to check allowed values: {e}"}
        )

    return warnings


def validate_entity(entity: str, file_path: Path, schema: Dict) -> Dict[str, Any]:
    """
    Validate a single entity file against its schema.

    Returns:
        Dictionary with validation results
    """
    checks = {}
    errors = []
    warnings = []

    # Check 1: File exists
    result = check_file_exists(file_path)
    checks["file_exists"] = result.to_dict()
    if result.status == "fail":
        errors.append({"entity": entity, "check": "file_exists", "message": result.message})
        # Can't continue if file doesn't exist
        return {
            "entity": entity,
            "path": str(file_path),
            "rows": 0,
            "columns_present": [],
            "checks": checks,
            "errors": errors,
            "warnings": warnings,
        }

    # Check 2: Non-empty
    result, row_count, columns_present = check_non_empty(file_path)
    checks["non_empty"] = result.to_dict()
    if result.status == "fail":
        errors.append({"entity": entity, "check": "non_empty", "message": result.message})
        return {
            "entity": entity,
            "path": str(file_path),
            "rows": row_count,
            "columns_present": columns_present,
            "checks": checks,
            "errors": errors,
            "warnings": warnings,
        }

    # Check 3: Required columns
    result = check_required_columns(columns_present, schema["required_columns"])
    checks["required_columns"] = result.to_dict()
    if result.status == "fail":
        errors.append({"entity": entity, "check": "required_columns", "message": result.message})

    # Check 4: Primary key uniqueness
    result = check_primary_key_unique(file_path, schema["primary_key"], columns_present)
    checks["primary_key_unique"] = result.to_dict()
    if result.status == "fail":
        errors.append({"entity": entity, "check": "primary_key_unique", "message": result.message})

    # Check 5: Constraints
    if "constraints" in schema:
        result, constraint_warnings = check_constraints(
            file_path, columns_present, schema["constraints"]
        )
        checks["constraints"] = result.to_dict()
        if result.status == "fail":
            errors.append({"entity": entity, "check": "constraints", "message": result.message})
        warnings.extend([{**w, "entity": entity} for w in constraint_warnings])

    # Check 6: Allowed values (warnings only)
    if "allowed_values" in schema:
        allowed_warnings = check_allowed_values(
            file_path, columns_present, schema["allowed_values"]
        )
        warnings.extend([{**w, "entity": entity} for w in allowed_warnings])

    return {
        "entity": entity,
        "path": str(file_path),
        "rows": row_count,
        "columns_present": columns_present,
        "checks": checks,
        "errors": errors,
        "warnings": warnings,
    }


def generate_validation_report(
    run_date: str, landing_dir: str, table_results: List[Dict[str, Any]]
) -> Dict[str, Any]:
    """Generate the final validation report."""
    all_errors = []
    all_warnings = []

    for result in table_results:
        all_errors.extend(result.pop("errors", []))
        all_warnings.extend(result.pop("warnings", []))

    failed_entities = len(
        [
            r
            for r in table_results
            if any(check.get("status") == "fail" for check in r.get("checks", {}).values())
        ]
    )

    status = "fail" if all_errors else "pass"

    return {
        "run_date": run_date,
        "run_ts_utc": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ"),
        "landing_dir": landing_dir,
        "status": status,
        "tables": table_results,
        "errors": all_errors,
        "warnings": all_warnings,
        "summary": {
            "entities_checked": len(table_results),
            "failed_entities": failed_entities,
            "total_errors": len(all_errors),
            "total_warnings": len(all_warnings),
        },
    }


def write_validation_report(storage: StorageManager, report: Dict[str, Any], run_date: str) -> str:
    """Write validation report using storage manager."""
    # Build report path
    report_path = f"observability/runs/run_date={run_date}/raw_validation_report.json"

    # For local storage, ensure directory exists
    if storage.target == "local":
        Path(f"observability/runs/run_date={run_date}").mkdir(parents=True, exist_ok=True)

    # Write report using storage manager
    storage.write_json(report, report_path)

    return storage.get_full_path(report_path)


def main():
    """Main validation workflow."""
    parser = argparse.ArgumentParser(
        description="Validate raw landing zone data against schema and quality rules"
    )
    parser.add_argument(
        "--run-date",
        type=str,
        default=datetime.now().strftime("%Y-%m-%d"),
        help="Run date in YYYY-MM-DD format (default: today)",
    )
    parser.add_argument(
        "--landing-dir",
        type=str,
        default="data/raw_landing",
        help="Landing directory with partitioned data (default: data/raw_landing)",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        default=True,
        help="Fail on any validation error (default: True)",
    )
    parser.add_argument(
        "--no-strict",
        dest="strict",
        action="store_false",
        help="Do not fail on validation errors (useful for development)",
    )
    parser.add_argument(
        "--target",
        type=str,
        choices=["local", "s3"],
        default="local",
        help="Storage target: local filesystem or S3 (default: local)",
    )
    parser.add_argument("--s3-bucket", type=str, help="S3 bucket name (required when --target=s3)")
    parser.add_argument(
        "--s3-prefix", type=str, default="cap", help="S3 object prefix for all data (default: cap)"
    )

    args = parser.parse_args()

    # Initialize storage manager
    try:
        storage = StorageManager(
            target=args.target, s3_bucket=args.s3_bucket, s3_prefix=args.s3_prefix
        )
    except ValueError as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 1

    landing_dir = args.landing_dir
    run_date = args.run_date

    print(f"Starting raw landing validation for run_date={run_date}")
    print(f"Storage target: {args.target}")
    if args.target == "s3":
        print(f"Landing directory: s3://{args.s3_bucket}/{args.s3_prefix}/{landing_dir}")
    else:
        print(f"Landing directory: {landing_dir}")
    print(f"Strict mode: {args.strict}")
    print("-" * 80)

    # Create temp directory for S3 downloads if needed
    temp_dir = None
    try:
        if args.target == "s3":
            temp_dir = tempfile.mkdtemp(prefix="validate_landing_")
            print(f"Using temp directory for S3 downloads: {temp_dir}\n")

        # Validate each entity
        table_results = []

        for entity, schema in REQUIRED_SCHEMAS.items():
            # Build file path in storage
            storage_path = f"{landing_dir}/{entity}/date={run_date}/{entity}.csv"

            # For S3, download to temp directory
            if args.target == "s3":
                local_file_path = Path(temp_dir) / f"{entity}.csv"

                # Download file if it exists
                if storage.exists(storage_path):
                    print(f"\nDownloading {entity} from S3...")
                    storage.read_file(storage_path, local_file_path)
                    validation_path = local_file_path
                else:
                    # File doesn't exist, validation will handle this
                    validation_path = local_file_path  # Will fail file_exists check
            else:
                validation_path = Path(storage_path)

            print(f"\nValidating {entity}...")
            result = validate_entity(entity, validation_path, schema)

            # Update path in result to show storage location
            result["path"] = storage.get_full_path(storage_path)
            table_results.append(result)

            # Print check results
            for check_name, check_result in result["checks"].items():
                status_symbol = "✓" if check_result["status"] == "pass" else "✗"
                print(f"  {status_symbol} {check_name}: {check_result['status']}")
                if check_result["status"] == "fail" and "message" in check_result:
                    print(f"    → {check_result['message']}")

        print(f"\n{'-' * 80}")

        # Generate report
        landing_display = storage.get_full_path(landing_dir)
        report = generate_validation_report(run_date, landing_display, table_results)

        # Write report
        report_path = write_validation_report(storage, report, run_date)
        print(f"✓ Validation report written to: {report_path}")

        # Print summary
        print("\nSummary:")
        print(f"  Entities checked: {report['summary']['entities_checked']}")
        print(f"  Failed entities: {report['summary']['failed_entities']}")
        print(f"  Total errors: {report['summary']['total_errors']}")
        print(f"  Total warnings: {report['summary']['total_warnings']}")
        print(f"  Status: {report['status'].upper()}")

        # Determine exit code
        if report["status"] == "fail" and args.strict:
            print("\n✗ Validation FAILED")
            return 2
        else:
            print("\n✓ Validation PASSED")
            return 0

    finally:
        # Clean up temp directory for S3
        if temp_dir and Path(temp_dir).exists():
            import shutil

            shutil.rmtree(temp_dir)


if __name__ == "__main__":
    sys.exit(main())
