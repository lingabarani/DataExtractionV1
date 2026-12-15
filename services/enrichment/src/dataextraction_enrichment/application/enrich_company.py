"""Local Stage 2 candidate extraction from intact staged evidence."""

from __future__ import annotations

import logging

from dataextraction_observability.logging import log_stage2_extraction

from dataextraction_infrastructure.storage.artifact_repository import (
    LocalEvidenceRepository,
    RightsClassification,
    StagedEvidence,
)

from dataextraction_enrichment.domain.entities import ExtractionResult, ObservationRef
from dataextraction_enrichment.extraction.evidence_extractor import extract_organization_candidates


def enrich_staged_company(
    staged: StagedEvidence,
    repository: LocalEvidenceRepository,
    *,
    observation: ObservationRef,
    max_input_bytes: int,
    max_scripts: int,
    max_candidates: int,
) -> ExtractionResult:
    """Extract only candidates from approved-labeled, checksum-verified bytes.

    The local label is not a legal source-rights approval. Callers must enforce
    current source policy before processing or promoting any candidate.
    """
    if staged.manifest.rights_classification is not RightsClassification.APPROVED:
        raise ValueError("Evidence rights label is not approved")
    if not isinstance(observation, ObservationRef) or (
        observation.scope != staged.manifest.scope
        or observation.observation_id != staged.manifest.artifact_id
        or observation.artifact_ref != staged.artifact_ref
        or observation.artifact_checksum != staged.manifest.checksum
    ):
        raise ValueError("Observation does not match staged artifact identity")
    content = repository.read_verified(staged)
    result = extract_organization_candidates(
        content,
        observation=observation,
        max_input_bytes=max_input_bytes,
        max_scripts=max_scripts,
        max_candidates=max_candidates,
    )
    log_stage2_extraction(
        logging.getLogger("dataextraction.enrichment"),
        scope=observation.scope,
        artifact_ref=observation.artifact_ref,
        candidate_count=len(result.claims),
        issues=(issue.value for issue in result.issues),
    )
    return result
