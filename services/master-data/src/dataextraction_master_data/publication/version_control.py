"""Pure Stage 6 approval preflight; no publication or authorization side effects."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from enum import StrEnum
from types import MappingProxyType
from typing import Mapping


class PublicationRejection(StrEnum):
    INVALID_APPROVAL = "invalid_approval"
    FUTURE_DECISION = "future_decision"
    EXPIRED = "expired"
    SCOPE_CHANGED = "scope_changed"
    IDENTITY_CHANGED = "identity_changed"
    CLAIM_CHANGED = "claim_changed"
    MASTER_CHANGED = "master_changed"
    SOURCE_POLICY_CHANGED = "source_policy_changed"
    POLICY_CHANGED = "policy_changed"
    SUPPRESSION_CHANGED = "suppression_changed"
    SUPPRESSED = "suppressed"


@dataclass(frozen=True, slots=True)
class PublicationApproval:
    approval_id: str
    decision: str
    scope: str
    canonical_id: str
    identity_version: int
    claim_versions: Mapping[str, int]
    expected_master_version: int
    source_policy_versions: Mapping[str, str]
    policy_version: str
    suppression_epoch: int
    eligible_fields: tuple[str, ...]
    manifest_refs: tuple[str, ...]
    decided_at: datetime
    expires_at: datetime

    def __post_init__(self) -> None:
        for name in ("claim_versions", "source_policy_versions"):
            value = getattr(self, name)
            if not isinstance(value, Mapping):
                raise ValueError(f"{name} must be a mapping")
            object.__setattr__(self, name, MappingProxyType(dict(value)))


@dataclass(frozen=True, slots=True)
class CurrentPublicationState:
    scope: str
    canonical_id: str
    identity_version: int
    claim_versions: Mapping[str, int]
    master_version: int
    source_policy_versions: Mapping[str, str]
    policy_version: str
    suppression_epoch: int
    suppressed: bool

    def __post_init__(self) -> None:
        for name in ("claim_versions", "source_policy_versions"):
            value = getattr(self, name)
            if not isinstance(value, Mapping):
                raise ValueError(f"{name} must be a mapping")
            object.__setattr__(self, name, MappingProxyType(dict(value)))


def _text(value: object, maximum: int) -> bool:
    return isinstance(value, str) and bool(value.strip()) and len(value) <= maximum


def _valid_versions(values: Mapping[str, int]) -> bool:
    return bool(values) and all(
        _text(key, 256) and type(version) is int and version >= 1 for key, version in values.items()
    )


def _valid_source_policies(values: Mapping[str, str]) -> bool:
    return bool(values) and all(_text(key, 128) and _text(version, 128) for key, version in values.items())


def _valid_refs(values: object, maximum: int) -> bool:
    return (
        isinstance(values, tuple)
        and bool(values)
        and all(_text(value, maximum) for value in values)
        and len(values) == len(set(values))
    )


def check_publication_approval(
    approval: PublicationApproval,
    current: CurrentPublicationState,
    *,
    as_of: datetime,
) -> tuple[PublicationRejection, ...]:
    """Check an approval against a current state snapshot before publication.

    A clear result is only a preflight result. The commit must repeat these
    checks atomically with its operation/version fence and receipt.
    """
    for name, value in (("as_of", as_of), ("decided_at", approval.decided_at), ("expires_at", approval.expires_at)):
        if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(f"{name} must be timezone-aware")
    reasons: list[PublicationRejection] = []
    if (
        not _text(approval.approval_id, 256)
        or approval.decision not in {"approved", "partial"}
        or not _text(approval.scope, 128)
        or not _text(approval.canonical_id, 256)
        or type(approval.identity_version) is not int
        or approval.identity_version < 1
        or type(approval.expected_master_version) is not int
        or approval.expected_master_version < 0
        or type(approval.suppression_epoch) is not int
        or approval.suppression_epoch < 0
        or not _text(approval.policy_version, 128)
        or not _valid_versions(approval.claim_versions)
        or not _valid_source_policies(approval.source_policy_versions)
        or not _valid_refs(approval.eligible_fields, 128)
        or not _valid_refs(approval.manifest_refs, 1024)
        or approval.expires_at <= approval.decided_at
    ):
        reasons.append(PublicationRejection.INVALID_APPROVAL)
    if approval.decided_at.astimezone(timezone.utc) > as_of.astimezone(timezone.utc):
        reasons.append(PublicationRejection.FUTURE_DECISION)
    if approval.expires_at.astimezone(timezone.utc) <= as_of.astimezone(timezone.utc):
        reasons.append(PublicationRejection.EXPIRED)
    if approval.scope != current.scope or approval.canonical_id != current.canonical_id:
        reasons.append(PublicationRejection.SCOPE_CHANGED)
    if approval.identity_version != current.identity_version:
        reasons.append(PublicationRejection.IDENTITY_CHANGED)
    if dict(approval.claim_versions) != dict(current.claim_versions):
        reasons.append(PublicationRejection.CLAIM_CHANGED)
    if approval.expected_master_version != current.master_version:
        reasons.append(PublicationRejection.MASTER_CHANGED)
    if dict(approval.source_policy_versions) != dict(current.source_policy_versions):
        reasons.append(PublicationRejection.SOURCE_POLICY_CHANGED)
    if approval.policy_version != current.policy_version:
        reasons.append(PublicationRejection.POLICY_CHANGED)
    if approval.suppression_epoch != current.suppression_epoch:
        reasons.append(PublicationRejection.SUPPRESSION_CHANGED)
    if current.suppressed:
        reasons.append(PublicationRejection.SUPPRESSED)
    return tuple(reasons)
