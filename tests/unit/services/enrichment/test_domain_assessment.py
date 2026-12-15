"""Domain association evidence cannot silently become official identity."""

from dataclasses import replace

import pytest

from dataextraction_enrichment.domain.entities import CandidateClaim, ObservationRef
from dataextraction_enrichment.intelligence.domain_verification import (
    AssociationSignal,
    AssociationState,
    DomainEvidence,
    assess_domain_candidate,
)


def _observation(scope: str = "tenant-1") -> ObservationRef:
    return ObservationRef(scope, "obs-1", "source-1", "policy-1", "a" * 64, "artifact-1", "b" * 64)


def _candidate(website: str = "https://example.invalid/about") -> CandidateClaim:
    return CandidateClaim(_observation(), "jsonld/0/url", "website_candidate", website, "jsonld-organization-v1")


def _evidence(signal: AssociationSignal, supports: bool = True) -> DomainEvidence:
    return DomainEvidence(_observation(), f"jsonld/0/{signal.value}", "https://example.invalid", signal, supports)


def test_same_name_without_location_and_authority_is_insufficient() -> None:
    assessment = assess_domain_candidate(_candidate(), (_evidence(AssociationSignal.NAME),), max_evidence=3)
    assert assessment.state is AssociationState.INSUFFICIENT
    assert assessment.website_host == "example.invalid"


def test_corroboration_is_present_but_not_verified_status() -> None:
    evidence = tuple(
        _evidence(signal)
        for signal in (
            AssociationSignal.NAME,
            AssociationSignal.LOCATION,
            AssociationSignal.AUTHORITATIVE,
        )
    )
    assessment = assess_domain_candidate(_candidate(), evidence, max_evidence=3)
    assert assessment.state is AssociationState.CORROBORATION_PRESENT
    assert assessment.contradicting_signals == frozenset()
    assert assessment.evidence == evidence
    assert all(item.evidence_path.startswith("jsonld/") for item in assessment.evidence)


def test_any_contradiction_overrides_support() -> None:
    evidence = tuple(
        _evidence(signal)
        for signal in (
            AssociationSignal.NAME,
            AssociationSignal.LOCATION,
            AssociationSignal.AUTHORITATIVE,
        )
    ) + (_evidence(AssociationSignal.LOCATION, False),)
    assessment = assess_domain_candidate(_candidate(), evidence, max_evidence=4)
    assert assessment.state is AssociationState.CONFLICT
    assert assessment.contradicting_signals == frozenset({AssociationSignal.LOCATION})


def test_cross_scope_or_other_host_evidence_is_rejected() -> None:
    for item in (
        replace(_evidence(AssociationSignal.NAME), observation=_observation("tenant-2")),
        replace(_evidence(AssociationSignal.NAME), website="https://other.invalid"),
    ):
        with pytest.raises(ValueError, match="scope|host"):
            assess_domain_candidate(_candidate(), (item,), max_evidence=2)


def test_invalid_host_and_unbounded_evidence_fail_closed() -> None:
    with pytest.raises(ValueError, match="invalid host"):
        assess_domain_candidate(_candidate("http://127.0.0.1"), (), max_evidence=2)
    with pytest.raises(ValueError, match="bounded"):
        assess_domain_candidate(_candidate(), (_evidence(AssociationSignal.NAME),) * 2, max_evidence=1)


def test_missing_signal_provenance_and_invalid_candidate_fail_closed() -> None:
    with pytest.raises(ValueError, match="evidence path"):
        replace(_evidence(AssociationSignal.NAME), evidence_path=" ")
    with pytest.raises(ValueError, match="evidence path"):
        replace(_evidence(AssociationSignal.NAME), evidence_path="x" * 1025)
    with pytest.raises(ValueError, match="website candidate"):
        assess_domain_candidate(None, (), max_evidence=1)  # type: ignore[arg-type]
