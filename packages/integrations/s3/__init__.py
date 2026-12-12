"""Portable S3-compatible object storage abstractions."""

from packages.integrations.s3.client import (
    LocalFilesystemObjectStore,
    ObjectStoreProtocol,
    build_object_store,
)

__all__ = [
    "LocalFilesystemObjectStore",
    "ObjectStoreProtocol",
    "build_object_store",
]
