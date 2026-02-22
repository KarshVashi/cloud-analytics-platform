"""
Unit tests for ingest_raw_to_landing.py

Tests the raw to landing ingestion workflow including:
- CSV metadata extraction
- Entity name derivation
- Partition directory creation
- File copying with metadata capture
- Manifest generation
"""

import sys
from pathlib import Path

import pytest

# Add src to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from ingest_raw_to_landing import (
    copy_file_to_landing,
    derive_entity_name,
    ensure_partition_directory,
    generate_manifest,
    get_csv_metadata,
    validate_inputs,
)
from storage_utils import StorageManager


@pytest.fixture
def local_storage():
    """Local StorageManager instance for unit tests (no S3 required)."""
    return StorageManager(target="local")


@pytest.fixture
def sample_csv(tmp_path):
    """Create a sample CSV file for testing."""
    csv_file = tmp_path / "test_customers.csv"
    csv_content = """customer_id,first_name,last_name,email
1,John,Doe,john@example.com
2,Jane,Smith,jane@example.com
3,Bob,Johnson,bob@example.com
"""
    csv_file.write_text(csv_content)
    return csv_file


@pytest.fixture
def empty_csv(tmp_path):
    """Create an empty CSV file (header only) for testing."""
    csv_file = tmp_path / "empty.csv"
    csv_content = "id,name,value\n"
    csv_file.write_text(csv_content)
    return csv_file


class TestDeriveEntityName:
    """Test entity name derivation from filenames."""

    def test_derive_entity_from_csv(self):
        """Test deriving entity name from CSV filename."""
        path = Path("customers.csv")
        assert derive_entity_name(path) == "customers"

    def test_derive_entity_from_path(self):
        """Test deriving entity name from full path."""
        path = Path("/data/raw/orders.csv")
        assert derive_entity_name(path) == "orders"

    def test_derive_entity_multiple_dots(self):
        """Test deriving entity name from filename with multiple dots."""
        path = Path("daily.customer.data.csv")
        assert derive_entity_name(path) == "daily.customer.data"


class TestGetCSVMetadata:
    """Test CSV metadata extraction."""

    def test_get_metadata_valid_csv(self, sample_csv):
        """Test extracting metadata from valid CSV."""
        metadata = get_csv_metadata(sample_csv)

        assert metadata["rows"] == 3
        assert metadata["columns"] == ["customer_id", "first_name", "last_name", "email"]
        assert metadata["bytes"] > 0
        assert isinstance(metadata["bytes"], int)

    def test_get_metadata_empty_csv(self, empty_csv):
        """Test extracting metadata from CSV with only header."""
        metadata = get_csv_metadata(empty_csv)

        assert metadata["rows"] == 0
        assert metadata["columns"] == ["id", "name", "value"]
        assert metadata["bytes"] > 0

    def test_get_metadata_nonexistent_file(self, tmp_path):
        """Test that nonexistent file raises error."""
        nonexistent = tmp_path / "nonexistent.csv"

        with pytest.raises(ValueError, match="Failed to read CSV metadata"):
            get_csv_metadata(nonexistent)


class TestEnsurePartitionDirectory:
    """Test partition directory creation and validation."""

    def test_create_new_partition(self, tmp_path, local_storage):
        """Test creating a new partition directory."""
        landing_dir = str(tmp_path / "landing")
        partition_path = ensure_partition_directory(
            local_storage, landing_dir, "customers", "2026-02-01", overwrite=False
        )

        partition_dir = Path(partition_path)
        assert partition_dir.exists()
        assert partition_dir.is_dir()
        assert str(partition_dir).endswith("customers/date=2026-02-01")

    def test_overwrite_existing_partition(self, tmp_path, local_storage):
        """Test overwriting an existing partition."""
        landing_dir = str(tmp_path / "landing")

        # Create initial partition with a file
        partition_path = ensure_partition_directory(
            local_storage, landing_dir, "customers", "2026-02-01", overwrite=False
        )
        test_file = Path(partition_path) / "test.txt"
        test_file.write_text("old data")

        # Overwrite
        new_partition_path = ensure_partition_directory(
            local_storage, landing_dir, "customers", "2026-02-01", overwrite=True
        )

        assert Path(new_partition_path).exists()
        assert not test_file.exists()  # Old file should be gone

    def test_existing_partition_without_overwrite(self, tmp_path, local_storage):
        """Test that existing partition raises error without overwrite flag."""
        landing_dir = str(tmp_path / "landing")

        # Create partition
        ensure_partition_directory(
            local_storage, landing_dir, "customers", "2026-02-01", overwrite=False
        )

        # Try to create again without overwrite
        with pytest.raises(FileExistsError, match="Partition already exists"):
            ensure_partition_directory(
                local_storage, landing_dir, "customers", "2026-02-01", overwrite=False
            )


class TestCopyFileToLanding:
    """Test file copying with metadata capture."""

    def test_copy_file_success(self, sample_csv, tmp_path, local_storage):
        """Test successful file copy with metadata."""
        partition_dir = tmp_path / "landing" / "customers" / "date=2026-02-01"
        partition_dir.mkdir(parents=True)

        result = copy_file_to_landing(local_storage, sample_csv, str(partition_dir), "customers")

        # Check result metadata
        assert result["entity"] == "customers"
        assert result["rows"] == 3
        assert result["status"] == "copied"
        assert len(result["columns"]) == 4
        assert result["bytes"] > 0

        # Check file was actually copied
        target_file = Path(result["target_path"])
        assert target_file.exists()
        assert target_file.name == sample_csv.name


class TestGenerateManifest:
    """Test manifest generation."""

    def test_generate_manifest_structure(self, tmp_path):
        """Test manifest has correct structure and required fields."""
        file_records = [
            {
                "entity": "customers",
                "source_path": "data/raw/customers.csv",
                "target_path": "data/raw_landing/customers/date=2026-02-01/customers.csv",
                "bytes": 12345,
                "rows": 100,
                "columns": ["id", "name"],
                "status": "copied",
            }
        ]

        manifest = generate_manifest(
            run_date="2026-02-01",
            source_dir=Path("data/raw"),
            landing_dir="data/raw_landing",
            file_records=file_records,
        )

        # Check required fields
        assert manifest["run_date"] == "2026-02-01"
        assert "run_ts_utc" in manifest
        assert manifest["run_ts_utc"].endswith("Z")  # UTC timezone
        assert manifest["source_dir"] == "data/raw"
        assert manifest["landing_dir"] == "data/raw_landing"
        assert manifest["files"] == file_records
        assert manifest["status"] == "success"

    def test_manifest_timestamp_format(self, tmp_path):
        """Test that manifest timestamp is in ISO8601 UTC format."""
        manifest = generate_manifest(
            run_date="2026-02-01",
            source_dir=Path("data/raw"),
            landing_dir=Path("data/raw_landing"),
            file_records=[],
        )

        # Validate ISO8601 format: YYYY-MM-DDTHH:MM:SSZ
        timestamp = manifest["run_ts_utc"]
        assert len(timestamp) == 20
        assert timestamp[10] == "T"
        assert timestamp[-1] == "Z"


class TestValidateInputs:
    """Test input validation."""

    def test_validate_valid_directory_with_csvs(self, tmp_path):
        """Test validation passes for directory with CSV files."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("id,name\n1,test\n")

        # Should not raise
        validate_inputs(tmp_path)

    def test_validate_nonexistent_directory(self, tmp_path):
        """Test validation fails for nonexistent directory."""
        nonexistent = tmp_path / "nonexistent"

        with pytest.raises(FileNotFoundError, match="Source directory does not exist"):
            validate_inputs(nonexistent)

    def test_validate_not_a_directory(self, tmp_path):
        """Test validation fails when path is not a directory."""
        file_path = tmp_path / "file.txt"
        file_path.write_text("test")

        with pytest.raises(ValueError, match="Source path is not a directory"):
            validate_inputs(file_path)

    def test_validate_no_csv_files(self, tmp_path):
        """Test validation fails when no CSV files found."""
        # Create directory with non-CSV file
        (tmp_path / "test.txt").write_text("test")

        with pytest.raises(ValueError, match="No CSV files found"):
            validate_inputs(tmp_path)


class TestEndToEndWorkflow:
    """Integration tests for the complete ingestion workflow."""

    def test_complete_ingestion_workflow(self, tmp_path, local_storage):
        """Test complete workflow from source to landing with manifest."""
        # Setup source directory with multiple CSV files
        source_dir = tmp_path / "raw"
        source_dir.mkdir()

        customers_csv = source_dir / "customers.csv"
        customers_csv.write_text("id,name\n1,Alice\n2,Bob\n")

        orders_csv = source_dir / "orders.csv"
        orders_csv.write_text("order_id,customer_id,amount\n100,1,50.00\n")

        # Setup landing directory
        landing_dir = tmp_path / "landing"
        run_date = "2026-02-01"

        # Process customers
        partition_path_customers = ensure_partition_directory(
            local_storage, str(landing_dir), "customers", run_date, overwrite=False
        )
        record_customers = copy_file_to_landing(
            local_storage, customers_csv, partition_path_customers, "customers"
        )

        # Process orders
        partition_path_orders = ensure_partition_directory(
            local_storage, str(landing_dir), "orders", run_date, overwrite=False
        )
        record_orders = copy_file_to_landing(
            local_storage, orders_csv, partition_path_orders, "orders"
        )

        # Generate manifest
        manifest = generate_manifest(
            run_date=run_date,
            source_dir=source_dir,
            landing_dir=str(landing_dir),
            file_records=[record_customers, record_orders],
        )

        # Verify landing structure
        assert (landing_dir / "customers" / f"date={run_date}" / "customers.csv").exists()
        assert (landing_dir / "orders" / f"date={run_date}" / "orders.csv").exists()

        # Verify manifest
        assert len(manifest["files"]) == 2
        assert manifest["files"][0]["entity"] == "customers"
        assert manifest["files"][1]["entity"] == "orders"
        assert manifest["status"] == "success"
