"""Reference-only Stage 5 hard-gate outcomes."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class FieldReason(StrEnum):
    SUPPRESSED = "suppressed"
    SOURCE_RIGHTS_DENIED = "source_rights_denied"
    MISSING_RIGHTS_DECISION = "missing_rights_decision"
    MISSING_EVIDENCE = "missing_evidence"
    EVIDENCE_UNVERIFIED = "evidence_unverified"
    UNRESOLVED_CONFLICT = "unresolved_conflict"
    UNVERIFIED = "unverified"
    FUTURE_VERIFICATION = "future_verification"
    STALE_VERIFICATION = "stale_verification"
    CONTACT_APPROVAL_PENDING = "contact_approval_pending"


@dataclass(frozen=True, slots=True)
class FieldEvaluation:
    field_name: str
    claim_id: str
    eligible: bool
    reasons: tuple[FieldReason, ...]


@dataclass(frozen=True, slots=True)
class ValidationEvaluation:
    company_eligible: bool
    contact_eligible: bool
    eligible_company_claim_ids: tuple[str, ...]
    eligible_contact_claim_ids: tuple[str, ...]
    missing_required_company_fields: tuple[str, ...]
    fields: tuple[FieldEvaluation, ...]
