"""
Storage Utilities Module

Provides unified interface for local and S3 storage operations.
Supports seamless switching between local filesystem and AWS S3.
"""

import json
import boto3
import shutil
from pathlib import Path
from typing import Union, Optional, List, Dict, Any
from botocore.exceptions import ClientError


class StorageBackend:
    """Abstract storage backend interface."""

    def write_file(self, source_path: Path, destination: str) -> None:
        """Write file to storage."""
        raise NotImplementedError

    def read_file(self, source: str, destination_path: Path) -> None:
        """Read file from storage."""
        raise NotImplementedError

    def write_json(self, data: Dict[str, Any], destination: str) -> None:
        """Write JSON data to storage."""
        raise NotImplementedError

    def read_json(self, source: str) -> Dict[str, Any]:
        """Read JSON data from storage."""
        raise NotImplementedError

    def list_files(self, prefix: str) -> List[str]:
        """List files under prefix."""
        raise NotImplementedError

    def delete_prefix(self, prefix: str) -> None:
        """Delete all files under prefix."""
        raise NotImplementedError

    def exists(self, path: str) -> bool:
        """Check if path exists."""
        raise NotImplementedError


class LocalStorage(StorageBackend):
    """Local filesystem storage backend."""

    def write_file(self, source_path: Path, destination: str) -> None:
        """Copy file to local destination."""
        dest_path = Path(destination)
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source_path, dest_path)

    def read_file(self, source: str, destination_path: Path) -> None:
        """Copy file from local source."""
        source_path = Path(source)
        destination_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source_path, destination_path)

    def write_json(self, data: Dict[str, Any], destination: str) -> None:
        """Write JSON to local file."""
        dest_path = Path(destination)
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        with open(dest_path, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=2)

    def read_json(self, source: str) -> Dict[str, Any]:
        """Read JSON from local file."""
        with open(source, 'r', encoding='utf-8') as f:
            return json.load(f)

    def list_files(self, prefix: str) -> List[str]:
        """List files under local prefix."""
        path = Path(prefix)
        if not path.exists():
            return []
        if path.is_file():
            return [str(path)]
        return [str(f) for f in path.rglob('*') if f.is_file()]

    def delete_prefix(self, prefix: str) -> None:
        """Delete local directory."""
        path = Path(prefix)
        if path.exists():
            if path.is_file():
                path.unlink()
            else:
                shutil.rmtree(path)

    def exists(self, path: str) -> bool:
        """Check if local path exists."""
        return Path(path).exists()


class S3Storage(StorageBackend):
    """AWS S3 storage backend."""

    def __init__(self, bucket: str, prefix: str = ""):
        """
        Initialize S3 storage backend.

        Args:
            bucket: S3 bucket name
            prefix: Optional prefix for all operations (e.g., 'cap')
        """
        self.bucket = bucket
        self.prefix = prefix.rstrip('/')
        self.s3_client = boto3.client('s3')

    def _build_key(self, path: str) -> str:
        """Build full S3 key with prefix."""
        path = path.lstrip('/')
        if self.prefix:
            return f"{self.prefix}/{path}"
        return path

    def write_file(self, source_path: Path, destination: str) -> None:
        """Upload file to S3."""
        key = self._build_key(destination)
        self.s3_client.upload_file(str(source_path), self.bucket, key)

    def read_file(self, source: str, destination_path: Path) -> None:
        """Download file from S3."""
        key = self._build_key(source)
        destination_path.parent.mkdir(parents=True, exist_ok=True)
        self.s3_client.download_file(self.bucket, key, str(destination_path))

    def write_json(self, data: Dict[str, Any], destination: str) -> None:
        """Write JSON to S3."""
        key = self._build_key(destination)
        json_data = json.dumps(data, indent=2)
        self.s3_client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=json_data.encode('utf-8'),
            ContentType='application/json'
        )

    def read_json(self, source: str) -> Dict[str, Any]:
        """Read JSON from S3."""
        key = self._build_key(source)
        response = self.s3_client.get_object(Bucket=self.bucket, Key=key)
        return json.loads(response['Body'].read().decode('utf-8'))

    def list_files(self, prefix: str) -> List[str]:
        """List objects under S3 prefix."""
        key_prefix = self._build_key(prefix)
        paginator = self.s3_client.get_paginator('list_objects_v2')

        keys = []
        for page in paginator.paginate(Bucket=self.bucket, Prefix=key_prefix):
            if 'Contents' in page:
                for obj in page['Contents']:
                    keys.append(obj['Key'])

        return keys

    def delete_prefix(self, prefix: str) -> None:
        """Delete all objects under S3 prefix."""
        keys = self.list_files(prefix)

        if not keys:
            return

        # Delete in batches of 1000 (S3 limit)
        for i in range(0, len(keys), 1000):
            batch = keys[i:i+1000]
            delete_objects = [{'Key': key} for key in batch]
            self.s3_client.delete_objects(
                Bucket=self.bucket,
                Delete={'Objects': delete_objects}
            )

    def exists(self, path: str) -> bool:
        """Check if S3 object exists."""
        key = self._build_key(path)
        try:
            self.s3_client.head_object(Bucket=self.bucket, Key=key)
            return True
        except ClientError as e:
            if e.response['Error']['Code'] == '404':
                return False
            raise


class StorageManager:
    """
    Unified storage manager that handles both local and S3 storage.
    """

    def __init__(self, target: str = 'local', s3_bucket: Optional[str] = None, s3_prefix: str = 'cap'):
        """
        Initialize storage manager.

        Args:
            target: 'local' or 's3'
            s3_bucket: S3 bucket name (required if target='s3')
            s3_prefix: S3 prefix for all operations
        """
        self.target = target

        if target == 's3':
            if not s3_bucket:
                raise ValueError("s3_bucket is required when target='s3'")
            self.backend = S3Storage(s3_bucket, s3_prefix)
        else:
            self.backend = LocalStorage()

    def write_file(self, source_path: Union[str, Path], destination: str) -> None:
        """Write file to storage."""
        self.backend.write_file(Path(source_path), destination)

    def read_file(self, source: str, destination_path: Union[str, Path]) -> None:
        """Read file from storage."""
        self.backend.read_file(source, Path(destination_path))

    def write_json(self, data: Dict[str, Any], destination: str) -> None:
        """Write JSON to storage."""
        self.backend.write_json(data, destination)

    def read_json(self, source: str) -> Dict[str, Any]:
        """Read JSON from storage."""
        return self.backend.read_json(source)

    def list_files(self, prefix: str) -> List[str]:
        """List files under prefix."""
        return self.backend.list_files(prefix)

    def delete_prefix(self, prefix: str) -> None:
        """Delete all files under prefix."""
        self.backend.delete_prefix(prefix)

    def exists(self, path: str) -> bool:
        """Check if path exists."""
        return self.backend.exists(path)

    def get_full_path(self, relative_path: str) -> str:
        """
        Get full path representation for display/logging.

        Args:
            relative_path: Relative path within storage

        Returns:
            Full path string (local path or s3:// URI)
        """
        if self.target == 's3':
            backend = self.backend
            key = backend._build_key(relative_path)
            return f"s3://{backend.bucket}/{key}"
        else:
            return str(Path(relative_path).absolute())
