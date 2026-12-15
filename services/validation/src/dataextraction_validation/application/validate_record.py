"""Local Stage 5 evidence-to-eligibility application boundary."""

from __future__ import annotations

from collections.abc import Mapping

from dataextraction_infrastructure.storage.artifact_repository import (
    LocalEvidenceRepository,
    StagedEvidence,
)

from dataextraction_validation.application.evaluate_publication import evaluate_publication
from dataextraction_validation.domain.entities import ValidationSnapshot
from dataextraction_validation.domain.quality_decision import ValidationEvaluation
from dataextraction_validation.domain.validation_policy import ValidationPolicy
from dataextraction_validation.evidence_validation.verify_evidence import verify_staged_evidence


def validate_staged_record(
    snapshot: ValidationSnapshot,
    policy: ValidationPolicy,
    *,
    staged_by_ref: Mapping[str, StagedEvidence],
    repository: LocalEvidenceRepository,
) -> ValidationEvaluation:
    """Verify local staged bytes before applying the Stage 5 hard gate.

    This result is advisory eligibility only. It does not create an approval,
    durable decision, outbox record, or publication authority.
    """
    verified = verify_staged_evidence(snapshot, staged_by_ref, repository)
    return evaluate_publication(snapshot, policy, verified_evidence_refs=verified)
