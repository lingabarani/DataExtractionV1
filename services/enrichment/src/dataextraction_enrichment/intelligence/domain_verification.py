"""Bounded domain association evidence assessment; never verifies ownership."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from dataextraction_enrichment.domain.entities import CandidateClaim, ObservationRef
from dataextraction_core.domain import host_from_website_candidate


class AssociationSignal(StrEnum):
    NAME = "name"
    LOCATION = "location"
    AUTHORITATIVE = "authoritative"
    IDENTIFIER = "identifier"


@dataclass(frozen=True, slots=True)
class DomainEvidence:
    observation: ObservationRef
    evidence_path: str
    website: str
    signal: AssociationSignal
    supports: bool

    def __post_init__(self) -> None:
        if not isinstance(self.observation, ObservationRef) or not isinstance(self.signal, AssociationSignal):
            raise ValueError("Domain evidence requires provenance and a known signal")
        if not isinstance(self.evidence_path, str) or not self.evidence_path.strip() or len(self.evidence_path) > 1024:
            raise ValueError("Domain evidence requires a bounded evidence path")
        if host_from_website_candidate(self.website) is None or type(self.supports) is not bool:
            raise ValueError("Domain evidence requires a valid website and explicit finding")


class AssociationState(StrEnum):
    CONFLICT = "conflict"
    INSUFFICIENT = "insufficient"
    CORROBORATION_PRESENT = "corroboration_present"


@dataclass(frozen=True, slots=True)
class DomainAssessment:
    state: AssociationState
    website_host: str
    supporting_signals: frozenset[AssociationSignal]
    contradicting_signals: frozenset[AssociationSignal]
    evidence: tuple[DomainEvidence, ...]


def assess_domain_candidate(
    candidate: CandidateClaim,
    evidence: tuple[DomainEvidence, ...],
    *,
    max_evidence: int,
) -> DomainAssessment:
    """Summarize same-scope evidence without granting official-domain status."""
    if not isinstance(candidate, CandidateClaim) or candidate.field_name != "website_candidate":
        raise ValueError("A website candidate claim is required")
    host = host_from_website_candidate(candidate.original_value)
    if host is None:
        raise ValueError("Website candidate has an invalid host")
    if (
        type(max_evidence) is not int
        or max_evidence < 1
        or not isinstance(evidence, tuple)
        or len(evidence) > max_evidence
    ):
        raise ValueError("Domain evidence must be a bounded immutable tuple")
    supporting: set[AssociationSignal] = set()
    contradicting: set[AssociationSignal] = set()
    for item in evidence:
        if not isinstance(item, DomainEvidence) or item.observation.scope != candidate.observation.scope:
            raise ValueError("Domain evidence must have the candidate scope and provenance")
        if host_from_website_candidate(item.website) != host:
            raise ValueError("Domain evidence must reference the candidate host")
        (supporting if item.supports else contradicting).add(item.signal)
    if contradicting:
        state = AssociationState.CONFLICT
    elif {AssociationSignal.NAME, AssociationSignal.LOCATION, AssociationSignal.AUTHORITATIVE} <= supporting:
        state = AssociationState.CORROBORATION_PRESENT
    else:
        state = AssociationState.INSUFFICIENT
    return DomainAssessment(state, host, frozenset(supporting), frozenset(contradicting), evidence)
