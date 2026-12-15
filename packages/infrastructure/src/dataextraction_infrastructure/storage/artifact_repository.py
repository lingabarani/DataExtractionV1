"""Evidence manifest handoff over bounded, local-only artifact staging."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from hashlib import sha256
from hmac import compare_digest

from .checksum import sha256_bytes
from .local_storage import LocalArtifactStore


class EvidenceIntegrityError(ValueError):
    """Raised when a staged artifact differs from its manifest."""


class RightsClassification(StrEnum):
    APPROVED = "approved"
    RESTRICTED = "restricted"
    QUARANTINED = "quarantined"


def _required_text(value: str, maximum: int, field: str) -> None:
    if not isinstance(value, str) or not value.strip() or len(value) > maximum:
        raise ValueError(f"{field} must be nonblank and at most {maximum} characters")


@dataclass(frozen=True, slots=True)
class EvidenceManifest:
    artifact_id: str
    checksum: str
    bytes: int
    content_type: str
    object_version: str
    rights_classification: RightsClassification
    retention_policy: str
    scope: str

    def __post_init__(self) -> None:
        _required_text(self.artifact_id, 256, "artifact_id")
        _required_text(self.content_type, 256, "content_type")
        _required_text(self.retention_policy, 128, "retention_policy")
        _required_text(self.scope, 128, "scope")
        if not isinstance(self.rights_classification, RightsClassification):
            raise ValueError("rights_classification must be recognized")
        if type(self.bytes) is not int or self.bytes < 0:
            raise ValueError("bytes must be a nonnegative integer")
        if len(self.checksum) != 64 or any(char not in "0123456789abcdef" for char in self.checksum):
            raise ValueError("checksum must be lowercase SHA-256")
        if self.object_version != self.checksum:
            raise ValueError("local object_version must equal the content checksum")

    def to_contract(self) -> dict[str, str | int]:
        """Return the checked-in evidence-manifest V1 contract shape."""
        return {
            "artifact_id": self.artifact_id,
            "checksum_algorithm": "sha256",
            "checksum": self.checksum,
            "bytes": self.bytes,
            "content_type": self.content_type,
            "object_version": self.object_version,
            "rights_classification": self.rights_classification.value,
            "retention_policy": self.retention_policy,
            "scope": self.scope,
        }


@dataclass(frozen=True, slots=True)
class StagedEvidence:
    artifact_ref: str
    manifest: EvidenceManifest


class LocalEvidenceRepository:
    """Stage and verify evidence locally; never authorize source use or publish."""

    def __init__(self, store: LocalArtifactStore) -> None:
        self._store = store

    @staticmethod
    def _key(scope: str, artifact_id: str) -> str:
        scope_hash = sha256(scope.encode("utf-8")).hexdigest()
        artifact_hash = sha256(artifact_id.encode("utf-8")).hexdigest()
        return f"{scope_hash}/{artifact_hash}"

    def stage(
        self,
        *,
        scope: str,
        artifact_id: str,
        content: bytes,
        content_type: str,
        rights_classification: RightsClassification,
        retention_policy: str,
    ) -> StagedEvidence:
        if not isinstance(content, bytes):
            raise TypeError("Evidence content must be bytes")
        checksum = sha256_bytes(content)
        manifest = EvidenceManifest(
            artifact_id=artifact_id,
            checksum=checksum,
            bytes=len(content),
            content_type=content_type,
            object_version=checksum,
            rights_classification=rights_classification,
            retention_policy=retention_policy,
            scope=scope,
        )
        artifact_ref = self._key(scope, artifact_id)
        self._store.put(artifact_ref, content)
        return StagedEvidence(artifact_ref=artifact_ref, manifest=manifest)

    def read_verified(self, staged: StagedEvidence) -> bytes:
        expected_ref = self._key(staged.manifest.scope, staged.manifest.artifact_id)
        if staged.artifact_ref != expected_ref:
            raise EvidenceIntegrityError("Artifact reference does not match manifest identity")
        content = self._store.get(staged.artifact_ref)
        if len(content) != staged.manifest.bytes or not compare_digest(sha256_bytes(content), staged.manifest.checksum):
            raise EvidenceIntegrityError("Staged artifact does not match manifest checksum or size")
        return content
