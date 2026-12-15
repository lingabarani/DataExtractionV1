"""Verify local staged evidence before Stage 5 hard-gate evaluation."""

from __future__ import annotations

from collections.abc import Mapping

from dataextraction_infrastructure.storage.artifact_repository import (
    EvidenceIntegrityError,
    LocalEvidenceRepository,
    RightsClassification,
    StagedEvidence,
)
from dataextraction_infrastructure.storage.local_storage import ArtifactTooLargeError

from dataextraction_validation.domain.entities import ValidationSnapshot


def verify_staged_evidence(
    snapshot: ValidationSnapshot,
    staged_by_ref: Mapping[str, StagedEvidence],
    repository: LocalEvidenceRepository,
) -> frozenset[str]:
    """Return only references with matching scope, approved label and intact bytes.

    The label is metadata, not proof of source rights; the separate rights gate
    still applies. Unexpected storage errors propagate for retry handling.
    """
    verified: set[str] = set()
    for claim in snapshot.claims:
        ref = claim.evidence_ref
        if not ref or ref in verified:
            continue
        staged = staged_by_ref.get(ref)
        if (
            staged is None
            or staged.artifact_ref != ref
            or staged.manifest.scope != snapshot.scope
            or staged.manifest.rights_classification is not RightsClassification.APPROVED
        ):
            continue
        try:
            repository.read_verified(staged)
        except (EvidenceIntegrityError, ArtifactTooLargeError, FileNotFoundError):
            continue
        verified.add(ref)
    return frozenset(verified)
