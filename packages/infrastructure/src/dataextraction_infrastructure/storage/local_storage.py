"""Path-safe, atomic local staging for development and controlled workers."""

import os
import tempfile
from pathlib import Path


class StoragePathError(ValueError):
    """Raised when an artifact path escapes the configured root."""


class ArtifactTooLargeError(ValueError):
    """Raised when an artifact exceeds the configured local staging bound."""


class ArtifactConflictError(FileExistsError):
    """Raised when an existing artifact key contains different bytes."""


class LocalArtifactStore:
    def __init__(self, root: Path, *, max_artifact_bytes: int) -> None:
        if type(max_artifact_bytes) is not int or max_artifact_bytes < 1:
            raise ValueError("max_artifact_bytes must be positive")
        self.root = root.resolve()
        self.max_artifact_bytes = max_artifact_bytes
        self.root.mkdir(parents=True, exist_ok=True)

    def _safe_path(self, key: str) -> Path:
        if not isinstance(key, str) or not key or Path(key).is_absolute() or "\\" in key or ":" in key:
            raise StoragePathError("Artifact key must be a relative POSIX path")
        parts = key.split("/")
        if any(part in {"", ".", ".."} for part in parts):
            raise StoragePathError("Artifact path escapes the configured root")
        candidate = self.root.joinpath(*parts)
        if self.root not in candidate.resolve().parents:
            raise StoragePathError("Artifact path escapes the configured root")
        if candidate.is_symlink() or any(parent.is_symlink() for parent in candidate.parents if parent != self.root):
            raise StoragePathError("Artifact path contains a symbolic link")
        return candidate

    def put(self, key: str, content: bytes) -> Path:
        if not isinstance(content, bytes):
            raise TypeError("Artifact content must be bytes")
        if len(content) > self.max_artifact_bytes:
            raise ArtifactTooLargeError("Artifact exceeds configured staging size")
        destination = self._safe_path(key)
        destination.parent.mkdir(parents=True, exist_ok=True)
        fd, temporary = tempfile.mkstemp(prefix=".artifact-", dir=destination.parent)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(content)
                stream.flush()
                os.fsync(stream.fileno())
            try:
                os.link(temporary, destination)
            except FileExistsError:
                if self.get(key) != content:
                    raise ArtifactConflictError("Artifact key already contains different bytes") from None
        finally:
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass
        return destination

    def get(self, key: str) -> bytes:
        with self._safe_path(key).open("rb") as stream:
            content = stream.read(self.max_artifact_bytes + 1)
        if len(content) > self.max_artifact_bytes:
            raise ArtifactTooLargeError("Artifact exceeds configured staging size")
        return content
