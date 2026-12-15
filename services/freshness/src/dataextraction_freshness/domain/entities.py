"""Pinned field-level freshness state; published value remains elsewhere."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum


class FreshnessStatus(StrEnum):
    UNKNOWN = "unknown"
    CURRENT = "current"
    DUE = "due"
    SUPPRESSED = "suppressed"


def _aware(value: datetime | None, name: str) -> None:
    if value is not None and (not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None):
        raise ValueError(f"{name} must be timezone-aware")


@dataclass(frozen=True, slots=True)
class FieldFreshnessState:
    scope: str
    canonical_id: str
    field_name: str
    policy_version: str
    suppression_epoch: int
    suppressed: bool
    last_success_at: datetime | None
    last_attempt_at: datetime | None
    next_due_at: datetime | None
    next_recheck_at: datetime | None
    evidence_hash: str | None

    def __post_init__(self) -> None:
        if any(
            not isinstance(value, str) or not value.strip()
            for value in (self.scope, self.canonical_id, self.field_name, self.policy_version)
        ):
            raise ValueError("Freshness state requires scoped field and policy identifiers")
        if type(self.suppression_epoch) is not int or self.suppression_epoch < 0:
            raise ValueError("Suppression epoch must be nonnegative")
        if type(self.suppressed) is not bool:
            raise ValueError("Suppression status must be boolean")
        for name in ("last_success_at", "last_attempt_at", "next_due_at", "next_recheck_at"):
            _aware(getattr(self, name), name)
        if self.evidence_hash is not None and (
            not isinstance(self.evidence_hash, str)
            or len(self.evidence_hash) != 64
            or any(char not in "0123456789abcdef" for char in self.evidence_hash)
        ):
            raise ValueError("Evidence hash must be lowercase SHA-256")
