"""Candidate-only Stage 2 local enrichment interface."""

from .application.enrich_company import enrich_staged_company
from .domain.entities import CandidateClaim, ExtractionIssue, ExtractionResult, ObservationRef
from .domain.taxonomy_models import (
    Category,
    CategoryAlias,
    TaxonomyIssue,
    TaxonomyReleaseCandidate,
    TaxonomyValidation,
)
from .taxonomy.hierarchy_resolver import validate_taxonomy_release
from .intelligence.domain_verification import (
    AssociationSignal,
    AssociationState,
    DomainAssessment,
    DomainEvidence,
    assess_domain_candidate,
)

__all__ = [
    "CandidateClaim",
    "Category",
    "CategoryAlias",
    "ExtractionIssue",
    "ExtractionResult",
    "ObservationRef",
    "TaxonomyIssue",
    "TaxonomyReleaseCandidate",
    "TaxonomyValidation",
    "enrich_staged_company",
    "validate_taxonomy_release",
    "AssociationSignal",
    "AssociationState",
    "DomainAssessment",
    "DomainEvidence",
    "assess_domain_candidate",
]
