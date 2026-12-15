"""Stage 2 evidence claims become lookup signals without identity promotion."""

from dataclasses import replace
from hashlib import sha256

import pytest

from dataextraction_enrichment.domain.entities import CandidateClaim, ObservationRef
from dataextraction_entity_resolution.matching import BlockingKey, BlockingKind
from dataextraction_entity_resolution.public import prepare_candidate


def claim(field_name, original_value):
    observation = ObservationRef(
        scope="tenant-1",
        observation_id="observation-1",
        source_id="fixture-source",
        source_policy_version="fixture-policy-v1",
        observation_hash=sha256(b"observation").hexdigest(),
        artifact_ref="artifact-1",
        artifact_checksum=sha256(b"artifact").hexdigest(),
    )
    return CandidateClaim(
        observation=observation,
        evidence_path=f"jsonld/0/0/0/{field_name}",
        field_name=field_name,
        original_value=original_value,
        extraction_method="jsonld-organization-v1",
    )


def test_handoff_preserves_original_claims_and_emits_lookup_only_keys():
    name = claim("name", "  Ａcme, GmbH  ")
    website = claim("website_candidate", "https://EXAMPLE.com/about")

    prepared = prepare_candidate((name, website), max_claims=3, max_keys=2)

    assert prepared.claims == (name, website)
    assert prepared.blocking_keys == frozenset(
        {
            BlockingKey(BlockingKind.NAME, "acme gmbh"),
            BlockingKey(BlockingKind.DOMAIN, "example.com"),
        }
    )
    assert prepared.unknown_claims == ()
    assert website.original_value == "https://EXAMPLE.com/about"


def test_malformed_website_remains_unknown_and_cross_scope_is_rejected():
    name = claim("name", "Example")
    malformed = claim("website_candidate", "https://user@example.com")
    prepared = prepare_candidate((name, malformed), max_claims=2, max_keys=2)
    assert prepared.unknown_claims == (malformed,)
    assert prepared.blocking_keys == frozenset({BlockingKey(BlockingKind.NAME, "example")})
    with pytest.raises(ValueError, match="scope and observation"):
        prepare_candidate(
            (name, replace(malformed, observation=replace(malformed.observation, scope="tenant-2"))),
            max_claims=2,
            max_keys=2,
        )


def test_claim_and_key_bounds_are_enforced():
    claims = (claim("name", "Example"), claim("website_candidate", "https://example.com"))
    with pytest.raises(ValueError, match="bounded"):
        prepare_candidate(claims, max_claims=1, max_keys=2)
    with pytest.raises(ValueError, match="key limit"):
        prepare_candidate(claims, max_claims=2, max_keys=1)
