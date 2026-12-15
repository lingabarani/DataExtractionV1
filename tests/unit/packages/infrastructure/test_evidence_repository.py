"""Local evidence handoff obeys the V1 manifest and detects tampering."""

import json
from dataclasses import replace
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from dataextraction_infrastructure.storage.artifact_repository import (
    EvidenceIntegrityError,
    LocalEvidenceRepository,
    RightsClassification,
)
from dataextraction_infrastructure.storage.local_storage import (
    ArtifactConflictError,
    LocalArtifactStore,
)


ROOT = Path(__file__).resolve().parents[4]


def _repository(tmp_path: Path) -> LocalEvidenceRepository:
    return LocalEvidenceRepository(LocalArtifactStore(tmp_path / "staging", max_artifact_bytes=32))


def _stage(repository: LocalEvidenceRepository, *, scope="fixture-scope", content=b"fixture"):
    return repository.stage(
        scope=scope,
        artifact_id="fixture-artifact",
        content=content,
        content_type="application/octet-stream",
        rights_classification=RightsClassification.QUARANTINED,
        retention_policy="fixture-retention",
    )


def test_local_evidence_matches_manifest_contract_and_replays_idempotently(tmp_path):
    repository = _repository(tmp_path)
    staged = _stage(repository)
    schema = json.loads((ROOT / "contracts/manifests/evidence_manifest.json").read_text(encoding="utf-8"))
    Draft202012Validator(schema).validate(staged.manifest.to_contract())
    assert repository.read_verified(staged) == b"fixture"
    assert _stage(repository) == staged
    with pytest.raises(ArtifactConflictError):
        _stage(repository, content=b"changed")


def test_artifact_reference_is_scope_bound_and_tampering_is_detected(tmp_path):
    repository = _repository(tmp_path)
    staged = _stage(repository)
    other = _stage(repository, scope="other-scope")
    assert staged.artifact_ref != other.artifact_ref
    assert "fixture-scope" not in staged.artifact_ref
    with pytest.raises(EvidenceIntegrityError, match="reference"):
        repository.read_verified(replace(staged, artifact_ref=other.artifact_ref))
    path = tmp_path / "staging" / staged.artifact_ref
    path.write_bytes(b"tampered")
    with pytest.raises(EvidenceIntegrityError, match="checksum"):
        repository.read_verified(staged)


def test_invalid_manifest_metadata_is_rejected_before_staging(tmp_path):
    repository = _repository(tmp_path)
    with pytest.raises(ValueError, match="scope"):
        _stage(repository, scope=" ")
    with pytest.raises(ValueError, match="rights_classification"):
        repository.stage(
            scope="fixture-scope",
            artifact_id="fixture-artifact",
            content=b"fixture",
            content_type="application/octet-stream",
            rights_classification="approved",
            retention_policy="fixture-retention",
        )
    assert not list((tmp_path / "staging").rglob("*"))
