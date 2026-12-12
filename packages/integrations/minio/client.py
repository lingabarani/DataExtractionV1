"""MinIO / S3-compatible object storage wrapper for raw evidence and lakehouse artifacts."""

from __future__ import annotations

from typing import Any

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import BotoCoreError, ClientError

from packages.core.config import PlatformSettings, get_settings
from packages.core.exceptions import StorageError
from packages.core.logging import redact_text


class ObjectStorageClient:
    """Portable S3-compatible object store targeting MinIO locally and AWS S3 in production."""

    def __init__(self, settings: PlatformSettings | None = None) -> None:
        self._settings = settings or get_settings()
        self.bucket_name = self._settings.s3_bucket_name
        endpoint_url = (
            self._settings.minio_endpoint
            if self._settings.storage_backend == "minio"
            else None
        )
        self._client: Any = boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            aws_access_key_id=(
                self._settings.minio_access_key
                if self._settings.storage_backend == "minio"
                else None
            ),
            aws_secret_access_key=(
                self._settings.minio_secret_key
                if self._settings.storage_backend == "minio"
                else None
            ),
            region_name=self._settings.s3_region,
            use_ssl=self._settings.s3_use_ssl,
            config=BotoConfig(
                signature_version="s3v4",
                connect_timeout=3,
                read_timeout=5,
                retries={"max_attempts": 2, "mode": "standard"},
            ),
        )

    def ensure_bucket(self) -> None:
        """Create target bucket if absent."""
        try:
            self._client.head_bucket(Bucket=self.bucket_name)
        except ClientError:
            try:
                self._client.create_bucket(Bucket=self.bucket_name)
            except (ClientError, BotoCoreError) as exc:
                raise StorageError(
                    f"Failed to ensure object bucket {self.bucket_name}: {redact_text(str(exc))}"
                ) from exc
        except BotoCoreError as exc:
            raise StorageError(
                f"Object storage connection failed: {redact_text(str(exc))}"
            ) from exc

    def put_bytes(
        self,
        key: str,
        payload: bytes,
        *,
        content_type: str = "application/x-ndjson",
    ) -> str:
        """Upload immutable bytes to object storage and return s3:// URI."""
        normalized_key = key.lstrip("/")
        try:
            self._client.put_object(
                Bucket=self.bucket_name,
                Key=normalized_key,
                Body=payload,
                ContentType=content_type,
            )
            return f"s3://{self.bucket_name}/{normalized_key}"
        except (ClientError, BotoCoreError) as exc:
            raise StorageError(
                f"Failed to write object {normalized_key}: {redact_text(str(exc))}"
            ) from exc

    def get_bytes(self, key: str) -> bytes:
        """Read object bytes from object storage."""
        normalized_key = key.lstrip("/")
        try:
            resp = self._client.get_object(Bucket=self.bucket_name, Key=normalized_key)
            body = resp["Body"].read()
            return bytes(body)
        except (ClientError, BotoCoreError) as exc:
            raise StorageError(
                f"Failed to read object {normalized_key}: {redact_text(str(exc))}"
            ) from exc

    def object_exists(self, key: str) -> bool:
        """Return True if an object exists at the specified key in the configured bucket."""
        normalized_key = key.lstrip("/")
        try:
            self._client.head_object(Bucket=self.bucket_name, Key=normalized_key)
            return True
        except ClientError:
            return False
        except BotoCoreError as exc:
            raise StorageError(
                f"Failed to check object {normalized_key}: {redact_text(str(exc))}"
            ) from exc

    def delete_object(self, key: str) -> None:
        """Remove an object at key if present."""
        normalized_key = key.lstrip("/")
        try:
            self._client.delete_object(Bucket=self.bucket_name, Key=normalized_key)
        except (ClientError, BotoCoreError) as exc:
            raise StorageError(
                f"Failed to delete object {normalized_key}: {redact_text(str(exc))}"
            ) from exc

    def list_prefix(self, prefix: str) -> list[str]:
        """List object keys matching a prefix cleanly."""
        normalized_prefix = prefix.lstrip("/")
        try:
            resp = self._client.list_objects_v2(
                Bucket=self.bucket_name,
                Prefix=normalized_prefix,
            )
            contents = resp.get("Contents") or []
            return [str(item["Key"]) for item in contents if "Key" in item]
        except (ClientError, BotoCoreError) as exc:
            raise StorageError(
                f"Failed to list prefix {normalized_prefix}: {redact_text(str(exc))}"
            ) from exc
