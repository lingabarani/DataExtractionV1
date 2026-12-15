"""Stage 5 hard gates are independent for company and contact claims."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from dataextraction_validation.public import (
    FieldClaim,
    FieldKind,
    FieldReason,
    ValidationPolicy,
    ValidationSnapshot,
    evaluate_publication,
)


NOW = datetime(2026, 12, 13, tzinfo=timezone.utc)
POLICY = ValidationPolicy(required_company_fields=frozenset({"name"}))


def _claim(field_name="name", kind=FieldKind.COMPANY, **changes):
    values = dict(
        field_name=field_name,
        kind=kind,
        claim_id=f"fixture-{field_name}",
        claim_version=1,
        evidence_ref="fixture-evidence",
        source_policy_version="fixture-source-policy-v1",
        rights_decision_ref="fixture-rights-decision",
        rights_eligible=True,
        suppressed=False,
        conflict_unresolved=False,
        verified_at=NOW - timedelta(days=1),
        valid_until=NOW + timedelta(days=1),
        verification_ref="fixture-verification",
    )
    values.update(changes)
    return FieldClaim(**values)


def _snapshot(*claims):
    return ValidationSnapshot(
        scope="fixture-scope",
        canonical_id="fixture-canonical",
        identity_version=2,
        policy_version="fixture-validation-policy-v1",
        suppression_epoch=3,
        evaluated_at=NOW,
        claims=claims,
    )


def _evaluate(snapshot, policy=POLICY, verified=frozenset({"fixture-evidence"})):
    return evaluate_publication(snapshot, policy, verified_evidence_refs=verified)


def test_company_only_snapshot_can_be_eligible_without_contact():
    result = _evaluate(_snapshot(_claim()))
    assert result.company_eligible
    assert not result.contact_eligible
    assert result.eligible_company_claim_ids == ("fixture-name",)
    assert result.eligible_contact_claim_ids == ()


def test_invalid_contact_does_not_block_eligible_company():
    contact = _claim("email", FieldKind.CONTACT, verification_ref=None)
    result = _evaluate(_snapshot(_claim(), contact))
    assert result.company_eligible
    assert not result.contact_eligible
    assert FieldReason.UNVERIFIED in result.fields[1].reasons
    assert FieldReason.CONTACT_APPROVAL_PENDING in result.fields[1].reasons


def test_contact_remains_ineligible_even_with_synthetic_verification_metadata():
    result = _evaluate(_snapshot(_claim(), _claim("email", FieldKind.CONTACT)))
    assert result.company_eligible
    assert not result.contact_eligible
    assert result.eligible_contact_claim_ids == ()
    assert FieldReason.CONTACT_APPROVAL_PENDING in result.fields[1].reasons


def test_present_but_unverified_evidence_reference_fails_closed():
    result = _evaluate(_snapshot(_claim()), verified=frozenset())
    assert not result.company_eligible
    assert FieldReason.EVIDENCE_UNVERIFIED in result.fields[0].reasons


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({"suppressed": True}, FieldReason.SUPPRESSED),
        ({"rights_eligible": False}, FieldReason.SOURCE_RIGHTS_DENIED),
        ({"rights_decision_ref": None}, FieldReason.MISSING_RIGHTS_DECISION),
        ({"evidence_ref": None}, FieldReason.MISSING_EVIDENCE),
        ({"conflict_unresolved": True}, FieldReason.UNRESOLVED_CONFLICT),
        ({"verified_at": None}, FieldReason.UNVERIFIED),
        ({"verified_at": NOW + timedelta(seconds=1)}, FieldReason.FUTURE_VERIFICATION),
        ({"valid_until": NOW}, FieldReason.STALE_VERIFICATION),
    ],
)
def test_required_company_field_hard_denials(changes, reason):
    result = _evaluate(_snapshot(_claim(**changes)))
    assert not result.company_eligible
    assert result.missing_required_company_fields == ("name",)
    assert reason in result.fields[0].reasons


def test_invalid_snapshot_and_policy_fail_before_business_evaluation():
    with pytest.raises(ValueError, match="nonempty"):
        ValidationPolicy(frozenset())
    with pytest.raises(ValueError, match="upstream resolution"):
        _snapshot(_claim(), replace(_claim(), claim_id="another"))
    with pytest.raises(ValueError, match="unique"):
        _snapshot(_claim(), _claim("region", claim_id="fixture-name"))
    with pytest.raises(ValueError, match="timezone"):
        replace(_snapshot(_claim()), evaluated_at=datetime(2026, 12, 13))
