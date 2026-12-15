"""Stage 2 candidates retain exact local evidence provenance."""

from dataclasses import replace
from hashlib import sha256
import json
import logging

import pytest

from dataextraction_enrichment.public import ExtractionIssue, ObservationRef, enrich_staged_company
from dataextraction_entity_resolution.public import prepare_candidate
from dataextraction_entity_resolution.matching import BlockingKey, BlockingKind
from dataextraction_infrastructure.storage.artifact_repository import (
    EvidenceIntegrityError,
    LocalEvidenceRepository,
    RightsClassification,
)
from dataextraction_infrastructure.storage.local_storage import LocalArtifactStore


HTML = b"""<script type="application/ld+json">{"@graph":[
  {"@type":"Organization","name":"Example SA","url":"https://example.invalid"},
  {"@type":"Person","name":"Other"}
]}</script>"""


def repository_for(tmp_path):
    return LocalEvidenceRepository(LocalArtifactStore(tmp_path, max_artifact_bytes=1024))


def stage(repository, content=HTML, rights=RightsClassification.APPROVED, artifact_id="observation-1"):
    return repository.stage(
        scope="tenant-1",
        artifact_id=artifact_id,
        content=content,
        content_type="text/html",
        rights_classification=rights,
        retention_policy="fixture-retention",
    )


def observation_for(staged):
    return ObservationRef(
        scope=staged.manifest.scope,
        observation_id=staged.manifest.artifact_id,
        source_id="fixture-source",
        source_policy_version="fixture-policy-v1",
        observation_hash=sha256(b"synthetic observation").hexdigest(),
        artifact_ref=staged.artifact_ref,
        artifact_checksum=staged.manifest.checksum,
    )


def enrich(staged, repository, **limits):
    return enrich_staged_company(
        staged,
        repository,
        observation=limits.get("observation", observation_for(staged)),
        max_input_bytes=limits.get("max_input_bytes", 1024),
        max_scripts=limits.get("max_scripts", 2),
        max_candidates=limits.get("max_candidates", 2),
    )


def test_jsonld_candidates_keep_scope_observation_and_evidence_path(tmp_path):
    repository = repository_for(tmp_path)
    staged = stage(repository)

    outcome = enrich(staged, repository)
    claims = outcome.claims

    assert outcome.issues == ()
    assert [(claim.field_name, claim.original_value) for claim in claims] == [
        ("name", "Example SA"),
        ("website_candidate", "https://example.invalid"),
    ]
    assert all(
        claim.observation.scope == "tenant-1" and claim.observation.observation_id == "observation-1"
        for claim in claims
    )
    assert all(claim.observation.artifact_ref == staged.artifact_ref for claim in claims)
    assert all(claim.observation.source_policy_version == "fixture-policy-v1" for claim in claims)
    assert all(claim.observation.artifact_checksum == staged.manifest.checksum for claim in claims)
    assert claims[0].evidence_path.endswith("/name")


def test_malformed_jsonld_and_nonorganization_are_unknown(tmp_path, caplog):
    repository = repository_for(tmp_path)
    staged = stage(repository, b'<script type="application/ld+json">{bad</script>')
    with caplog.at_level(logging.WARNING, logger="dataextraction.enrichment"):
        assert enrich(staged, repository).issues == (ExtractionIssue.MALFORMED_JSONLD,)
    assert json.loads(caplog.records[-1].message)["issues"] == ["malformed_jsonld"]
    assert enrich(staged, repository).claims == ()
    other = stage(
        repository, b'<script type="application/ld+json">{"@type":"Person"}</script>', artifact_id="observation-2"
    )
    assert enrich(other, repository).issues == (ExtractionIssue.NO_ORGANIZATION_CANDIDATE,)


def test_invalid_utf8_is_reported_without_claims(tmp_path):
    repository = repository_for(tmp_path)
    staged = stage(repository, b"\xff")
    outcome = enrich(staged, repository)
    assert outcome.claims == ()
    assert outcome.issues == (ExtractionIssue.INVALID_UTF8,)


def test_one_malformed_script_blocks_otherwise_valid_candidates(tmp_path):
    repository = repository_for(tmp_path)
    staged = stage(
        repository,
        HTML + b'<script type="application/ld+json">{bad</script>',
    )
    outcome = enrich(staged, repository)
    assert outcome.claims == ()
    assert outcome.issues == (ExtractionIssue.MALFORMED_JSONLD,)


def test_tampered_or_restricted_evidence_cannot_produce_candidates(tmp_path):
    repository = repository_for(tmp_path)
    staged = stage(repository)
    (tmp_path / staged.artifact_ref).write_bytes(b"tampered")
    with pytest.raises(EvidenceIntegrityError):
        enrich(staged, repository)
    restricted = replace(
        staged, manifest=replace(staged.manifest, rights_classification=RightsClassification.RESTRICTED)
    )
    with pytest.raises(ValueError, match="rights label"):
        enrich(restricted, repository)


def test_explicit_byte_and_candidate_limits_fail_closed(tmp_path):
    repository = repository_for(tmp_path)
    staged = stage(repository)
    with pytest.raises(ValueError, match="byte limit"):
        enrich(staged, repository, max_input_bytes=4)
    with pytest.raises(ValueError, match="Candidate claim limit"):
        enrich(staged, repository, max_candidates=1)


def test_mismatched_observation_scope_reference_or_checksum_is_rejected(tmp_path):
    repository = repository_for(tmp_path)
    staged = stage(repository)
    observation = observation_for(staged)
    for change in (
        {"scope": "tenant-2"},
        {"observation_id": "other-observation"},
        {"artifact_ref": "other-ref"},
        {"artifact_checksum": "0" * 64},
    ):
        with pytest.raises(ValueError, match="does not match"):
            enrich(staged, repository, observation=replace(observation, **change))


def test_verified_local_evidence_flows_to_stage3_lookup_signals(tmp_path):
    repository = repository_for(tmp_path)
    staged = stage(repository)
    outcome = enrich(staged, repository)
    assert outcome.issues == ()
    claims = outcome.claims

    prepared = prepare_candidate(claims, max_claims=2, max_keys=2)

    assert prepared.scope == staged.manifest.scope
    assert prepared.claims[0].observation.source_id == "fixture-source"
    assert prepared.blocking_keys == frozenset(
        {
            BlockingKey(BlockingKind.NAME, "example sa"),
            BlockingKey(BlockingKind.DOMAIN, "example.invalid"),
        }
    )
    assert prepared.claims == claims
