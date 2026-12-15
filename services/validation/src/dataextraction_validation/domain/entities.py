"""Pinned, reference-only inputs for Stage 5 field eligibility."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum


class FieldKind(StrEnum):
    COMPANY = "company"
    CONTACT = "contact"


def _required(value: str, name: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} is required")


def _aware(value: datetime, name: str) -> None:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")


@dataclass(frozen=True, slots=True)
class FieldClaim:
    field_name: str
    kind: FieldKind
    claim_id: str
    claim_version: int
    evidence_ref: str | None
    source_policy_version: str
    rights_decision_ref: str | None
    rights_eligible: bool
    suppressed: bool
    conflict_unresolved: bool
    verified_at: datetime | None
    valid_until: datetime | None
    verification_ref: str | None

    def __post_init__(self) -> None:
        for name in ("field_name", "claim_id", "source_policy_version"):
            _required(getattr(self, name), name)
        if not isinstance(self.kind, FieldKind) or type(self.claim_version) is not int or self.claim_version < 1:
            raise ValueError("Field kind and positive claim version are required")
        if any(
            type(getattr(self, name)) is not bool for name in ("rights_eligible", "suppressed", "conflict_unresolved")
        ):
            raise ValueError("Field policy flags must be booleans")
        for name in ("verified_at", "valid_until"):
            value = getattr(self, name)
            if value is not None:
                _aware(value, name)


@dataclass(frozen=True, slots=True)
class ValidationSnapshot:
    scope: str
    canonical_id: str
    identity_version: int
    policy_version: str
    suppression_epoch: int
    evaluated_at: datetime
    claims: tuple[FieldClaim, ...]

    def __post_init__(self) -> None:
        for name in ("scope", "canonical_id", "policy_version"):
            _required(getattr(self, name), name)
        if type(self.identity_version) is not int or self.identity_version < 1:
            raise ValueError("Positive identity version is required")
        if type(self.suppression_epoch) is not int or self.suppression_epoch < 0:
            raise ValueError("Nonnegative suppression epoch is required")
        _aware(self.evaluated_at, "evaluated_at")
        if not isinstance(self.claims, tuple) or any(not isinstance(item, FieldClaim) for item in self.claims):
            raise ValueError("Claims must be an immutable tuple of field claims")
        names = [claim.field_name for claim in self.claims]
        if len(names) != len(set(names)):
            raise ValueError("Conflicting claims for one field require upstream resolution")
        claim_ids = [claim.claim_id for claim in self.claims]
        if len(claim_ids) != len(set(claim_ids)):
            raise ValueError("Claim IDs must be unique within the pinned snapshot")
