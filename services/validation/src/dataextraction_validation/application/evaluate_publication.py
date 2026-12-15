"""Apply hard gates before any Stage 5 scoring or durable approval."""

from __future__ import annotations

from dataextraction_validation.domain.entities import FieldClaim, FieldKind, ValidationSnapshot
from dataextraction_validation.domain.quality_decision import (
    FieldEvaluation,
    FieldReason,
    ValidationEvaluation,
)
from dataextraction_validation.domain.validation_policy import ValidationPolicy


def _evaluate_field(
    claim: FieldClaim,
    snapshot: ValidationSnapshot,
    verified_evidence_refs: frozenset[str],
) -> FieldEvaluation:
    reasons: list[FieldReason] = []
    if claim.suppressed:
        reasons.append(FieldReason.SUPPRESSED)
    if not claim.rights_eligible:
        reasons.append(FieldReason.SOURCE_RIGHTS_DENIED)
    if not claim.rights_decision_ref or not claim.rights_decision_ref.strip():
        reasons.append(FieldReason.MISSING_RIGHTS_DECISION)
    if not claim.evidence_ref or not claim.evidence_ref.strip():
        reasons.append(FieldReason.MISSING_EVIDENCE)
    elif claim.evidence_ref not in verified_evidence_refs:
        reasons.append(FieldReason.EVIDENCE_UNVERIFIED)
    if claim.kind is FieldKind.CONTACT:
        reasons.append(FieldReason.CONTACT_APPROVAL_PENDING)
    if claim.conflict_unresolved:
        reasons.append(FieldReason.UNRESOLVED_CONFLICT)
    if (
        claim.verified_at is None
        or claim.valid_until is None
        or not claim.verification_ref
        or not claim.verification_ref.strip()
    ):
        reasons.append(FieldReason.UNVERIFIED)
    elif claim.verified_at > snapshot.evaluated_at:
        reasons.append(FieldReason.FUTURE_VERIFICATION)
    elif snapshot.evaluated_at >= claim.valid_until or claim.valid_until <= claim.verified_at:
        reasons.append(FieldReason.STALE_VERIFICATION)
    return FieldEvaluation(claim.field_name, claim.claim_id, not reasons, tuple(reasons))


def evaluate_publication(
    snapshot: ValidationSnapshot,
    policy: ValidationPolicy,
    *,
    verified_evidence_refs: frozenset[str],
) -> ValidationEvaluation:
    """Evaluate one pinned snapshot; never persist or issue an approval artifact."""
    if not isinstance(verified_evidence_refs, frozenset):
        raise ValueError("Verified evidence references must be an immutable set")
    fields = tuple(_evaluate_field(claim, snapshot, verified_evidence_refs) for claim in snapshot.claims)
    by_name = {field.field_name: field for field in fields}
    claims_by_name = {claim.field_name: claim for claim in snapshot.claims}
    missing = tuple(
        sorted(
            name
            for name in policy.required_company_fields
            if name not in by_name or not by_name[name].eligible or claims_by_name[name].kind is not FieldKind.COMPANY
        )
    )
    company_ids = tuple(
        field.claim_id
        for field, claim in zip(fields, snapshot.claims)
        if field.eligible and claim.kind is FieldKind.COMPANY
    )
    contact_ids = tuple(
        field.claim_id
        for field, claim in zip(fields, snapshot.claims)
        if field.eligible and claim.kind is FieldKind.CONTACT
    )
    contact_claims = tuple(claim for claim in snapshot.claims if claim.kind is FieldKind.CONTACT)
    return ValidationEvaluation(
        company_eligible=not missing,
        contact_eligible=bool(contact_claims) and len(contact_ids) == len(contact_claims),
        eligible_company_claim_ids=company_ids,
        eligible_contact_claim_ids=contact_ids,
        missing_required_company_fields=missing,
        fields=fields,
    )
