"""Immutable source governance inputs for Stage 1 collection planning."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum


class SourceStatus(StrEnum):
    DRAFT = "draft"
    APPROVED = "approved"
    REVOKED = "revoked"


def _valid_timestamp(value: datetime) -> bool:
    return value.tzinfo is not None and value.utcoffset() is not None


@dataclass(frozen=True, slots=True)
class SourcePolicy:
    source_id: str
    version: str
    status: SourceStatus
    approval_reference: str | None
    expires_at: datetime | None
    jurisdictions: frozenset[str]
    methods: frozenset[str]
    fields: frozenset[str]
    max_requests_per_run: int
    max_bytes_per_run: int
    max_concurrency: int

    def __post_init__(self) -> None:
        if not isinstance(self.status, SourceStatus):
            raise ValueError("Source status must be recognized")
        if not self.source_id.strip() or not self.version.strip():
            raise ValueError("Source ID and policy version are required")
        if self.approval_reference is not None and not self.approval_reference.strip():
            raise ValueError("Approval reference cannot be blank")
        if self.expires_at is not None and not _valid_timestamp(self.expires_at):
            raise ValueError("Source expiry must have a timezone")
        if any(not isinstance(group, frozenset) for group in (self.jurisdictions, self.methods, self.fields)):
            raise ValueError("Policy allowlists must be immutable sets")
        if any(not value.strip() for group in (self.jurisdictions, self.methods, self.fields) for value in group):
            raise ValueError("Policy allowlists cannot contain blank values")
        if self.max_requests_per_run < 0 or self.max_bytes_per_run < 0 or self.max_concurrency < 0:
            raise ValueError("Source limits cannot be negative")


@dataclass(frozen=True, slots=True)
class CollectionIntent:
    source_id: str
    policy_version: str
    jurisdiction: str
    method: str
    fields: frozenset[str]
    requested_at: datetime
    estimated_requests: int
    estimated_bytes: int
    concurrency: int

    def __post_init__(self) -> None:
        if not all(
            (self.source_id.strip(), self.policy_version.strip(), self.jurisdiction.strip(), self.method.strip())
        ):
            raise ValueError("Collection identity, jurisdiction and method are required")
        if not isinstance(self.fields, frozenset):
            raise ValueError("Collection fields must be an immutable set")
        if not self.fields or any(not field.strip() for field in self.fields):
            raise ValueError("Collection fields must be explicit and nonempty")
        if not _valid_timestamp(self.requested_at):
            raise ValueError("Collection timestamp must have a timezone")
        if self.estimated_requests < 1 or self.estimated_bytes < 0 or self.concurrency < 1:
            raise ValueError("Collection estimates must be bounded and nonnegative")


@dataclass(frozen=True, slots=True)
class CollectionDecision:
    allowed: bool
    reason: str
    source_id: str
    policy_version: str
