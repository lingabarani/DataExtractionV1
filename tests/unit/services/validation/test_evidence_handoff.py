"""Local Stage 5 evidence checks reject missing, damaged and cross-scope artifacts."""

from datetime import datetime, timedelta, timezone
from dataclasses import replace

from dataextraction_infrastructure.storage.artifact_repository import (
    LocalEvidenceRepository,
    RightsClassification,
)
from dataextraction_infrastructure.storage.local_storage import LocalArtifactStore
from dataextraction_validation.public import (
    FieldClaim,
    FieldKind,
    FieldReason,
    ValidationPolicy,
    ValidationSnapshot,
    validate_staged_record,
)


NOW = datetime(2026, 12, 13, tzinfo=timezone.utc)
POLICY = ValidationPolicy(frozenset({"name"}))


def _stage(
    repository,
    *,
    scope="fixture-scope",
    artifact_id="fixture-artifact",
    rights=RightsClassification.APPROVED,
):
    return repository.stage(
        scope=scope,
        artifact_id=artifact_id,
        content=b"synthetic evidence",
        content_type="application/octet-stream",
        rights_classification=rights,
        retention_policy="fixture-retention",
    )


def _snapshot(ref):
    claim = FieldClaim(
        field_name="name",
        kind=FieldKind.COMPANY,
        claim_id="fixture-claim",
        claim_version=1,
        evidence_ref=ref,
        source_policy_version="fixture-source-v1",
        rights_decision_ref="fixture-rights-decision",
        rights_eligible=True,
        suppressed=False,
        conflict_unresolved=False,
        verified_at=NOW - timedelta(days=1),
        valid_until=NOW + timedelta(days=1),
        verification_ref="fixture-field-verification",
    )
    return ValidationSnapshot(
        scope="fixture-scope",
        canonical_id="fixture-canonical",
        identity_version=1,
        policy_version="fixture-validation-v1",
        suppression_epoch=0,
        evaluated_at=NOW,
        claims=(claim,),
    )


def _evaluate(snapshot, artifacts, repository):
    return validate_staged_record(snapshot, POLICY, staged_by_ref=artifacts, repository=repository)


def test_intact_approved_local_artifact_can_support_company_claim(tmp_path):
    repository = LocalEvidenceRepository(LocalArtifactStore(tmp_path, max_artifact_bytes=64))
    staged = _stage(repository)
    snapshot = _snapshot(staged.artifact_ref)
    result = _evaluate(snapshot, {staged.artifact_ref: staged}, repository)
    assert result.company_eligible


def test_missing_tampered_restricted_and_wrong_scope_artifacts_fail_closed(tmp_path):
    repository = LocalEvidenceRepository(LocalArtifactStore(tmp_path, max_artifact_bytes=64))
    approved = _stage(repository)
    snapshot = _snapshot(approved.artifact_ref)
    assert not _evaluate(snapshot, {}, repository).company_eligible
    path = tmp_path / approved.artifact_ref
    path.write_bytes(b"tampered evidence")
    tampered = _evaluate(snapshot, {approved.artifact_ref: approved}, repository)
    assert FieldReason.EVIDENCE_UNVERIFIED in tampered.fields[0].reasons

    foreign = _stage(repository, scope="other-scope")
    foreign_snapshot = _snapshot(foreign.artifact_ref)
    wrong_scope = _evaluate(foreign_snapshot, {foreign.artifact_ref: foreign}, repository)
    assert not wrong_scope.company_eligible
    restricted = _stage(repository, artifact_id="fixture-restricted", rights=RightsClassification.RESTRICTED)
    restricted_snapshot = _snapshot(restricted.artifact_ref)
    assert not _evaluate(restricted_snapshot, {restricted.artifact_ref: restricted}, repository).company_eligible


def test_integrated_validation_keeps_contact_ineligible_without_blocking_company(tmp_path):
    repository = LocalEvidenceRepository(LocalArtifactStore(tmp_path, max_artifact_bytes=64))
    staged = _stage(repository)
    company = _snapshot(staged.artifact_ref)
    contact = replace(company.claims[0], field_name="email", kind=FieldKind.CONTACT, claim_id="contact-1")
    snapshot = replace(company, claims=(company.claims[0], contact))

    result = _evaluate(snapshot, {staged.artifact_ref: staged}, repository)

    assert result.company_eligible
    assert not result.contact_eligible
    assert result.eligible_contact_claim_ids == ()
    assert FieldReason.CONTACT_APPROVAL_PENDING in result.fields[1].reasons
