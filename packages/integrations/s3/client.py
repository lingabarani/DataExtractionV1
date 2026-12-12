"""Portable S3-compatible object storage protocol and local/MinIO/AWS adapters."""

from __future__ import annotations

from pathlib import Path
from typing import Protocol, runtime_checkable

from packages.core.config import PlatformSettings, get_settings
from packages.core.exceptions import StorageError
from packages.integrations.minio import ObjectStorageClient


@runtime_checkable
class ObjectStoreProtocol(Protocol):
    """Unified interface satisfied by MinIO/S3 ObjectStorageClient and local filesystem stores."""

    bucket_name: str

    def ensure_bucket(self) -> None: ...

    def put_bytes(
        self,
        key: str,
        payload: bytes,
        *,
        content_type: str = "application/octet-stream",
    ) -> str: ...

    def get_bytes(self, key: str) -> bytes: ...

    def object_exists(self, key: str) -> bool: ...

    def delete_object(self, key: str) -> None: ...

    def list_prefix(self, prefix: str) -> list[str]: ...


class LocalFilesystemObjectStore:
    """Deterministic local-disk S3-compatible store for isolated tests and offline sandboxes."""

    def __init__(self, root_dir: Path, *, bucket_name: str = "dataextraction-local") -> None:
        self.root_dir = root_dir.resolve()
        self.bucket_name = bucket_name
        self._bucket_root = (self.root_dir / self.bucket_name).resolve()

    def ensure_bucket(self) -> None:
        self._bucket_root.mkdir(parents=True, exist_ok=True)

    def _resolve_key(self, key: str) -> Path:
        normalized = key.lstrip("/").replace("\\", "/")
        candidate = (self._bucket_root / normalized).resolve()
        if not candidate.is_relative_to(self._bucket_root):
            raise StorageError("Path traversal blocked in object store key resolution")
        return candidate

    def put_bytes(
        self,
        key: str,
        payload: bytes,
        *,
        content_type: str = "application/octet-stream",
    ) -> str:
        self.ensure_bucket()
        target = self._resolve_key(key)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(payload)
        return f"s3://{self.bucket_name}/{key.lstrip('/')}"

    def get_bytes(self, key: str) -> bytes:
        target = self._resolve_key(key)
        if not target.exists():
            raise StorageError(f"Object not found at {key}")
        return target.read_bytes()

    def object_exists(self, key: str) -> bool:
        return self._resolve_key(key).is_file()

    def delete_object(self, key: str) -> None:
        target = self._resolve_key(key)
        if target.exists():
            target.unlink()

    def list_prefix(self, prefix: str) -> list[str]:
        if not self._bucket_root.exists():
            return []
        clean_prefix = prefix.lstrip("/").replace("\\", "/")
        results: list[str] = []
        for path in self._bucket_root.rglob("*"):
            if path.is_file():
                rel = path.relative_to(self._bucket_root).as_posix()
                if rel.startswith(clean_prefix):
                    results.append(rel)
        return sorted(results)


def build_object_store(settings: PlatformSettings | None = None) -> ObjectStoreProtocol:
    """Build portable S3/MinIO object store from active environment settings."""
    cfg = settings or get_settings()
    return ObjectStorageClient(cfg)
