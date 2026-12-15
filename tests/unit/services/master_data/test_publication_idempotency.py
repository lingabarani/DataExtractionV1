"""Stage 6 preflight regression checks; publication remains disabled."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from dataextraction_master_data.publication.version_control import (
    CurrentPublicationState,
    PublicationApproval,
    PublicationRejection,
    check_publication_approval,
)


NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


def example_pair():
    approval = PublicationApproval(
        approval_id="approval-1",
        decision="approved",
        scope="tenant-1",
        canonical_id="company-1",
        identity_version=3,
        claim_versions={"claim-1": 2},
        expected_master_version=4,
        source_policy_versions={"source-1": "v2"},
        policy_version="policy-2",
        suppression_epoch=1,
        eligible_fields=("name",),
        manifest_refs=("manifest-1",),
        decided_at=NOW - timedelta(minutes=1),
        expires_at=NOW + timedelta(hours=1),
    )
    current = CurrentPublicationState(
        scope="tenant-1",
        canonical_id="company-1",
        identity_version=3,
        claim_versions={"claim-1": 2},
        master_version=4,
        source_policy_versions={"source-1": "v2"},
        policy_version="policy-2",
        suppression_epoch=1,
        suppressed=False,
    )
    return approval, current


def test_matching_approval_is_preflight_clear():
    approval, current = example_pair()
    assert check_publication_approval(approval, current, as_of=NOW) == ()


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"identity_version": 4}, PublicationRejection.IDENTITY_CHANGED),
        ({"claim_versions": {"claim-1": 3}}, PublicationRejection.CLAIM_CHANGED),
        ({"master_version": 5}, PublicationRejection.MASTER_CHANGED),
        ({"source_policy_versions": {"source-1": "v3"}}, PublicationRejection.SOURCE_POLICY_CHANGED),
        ({"policy_version": "policy-3"}, PublicationRejection.POLICY_CHANGED),
        ({"suppression_epoch": 2}, PublicationRejection.SUPPRESSION_CHANGED),
        ({"suppressed": True}, PublicationRejection.SUPPRESSED),
        ({"scope": "tenant-2"}, PublicationRejection.SCOPE_CHANGED),
        ({"canonical_id": "company-2"}, PublicationRejection.SCOPE_CHANGED),
    ],
)
def test_changed_authoritative_state_is_rejected(change, reason):
    approval, current = example_pair()
    assert reason in check_publication_approval(approval, replace(current, **change), as_of=NOW)


def test_expired_and_nonapproval_decisions_are_rejected():
    approval, current = example_pair()
    assert PublicationRejection.EXPIRED in check_publication_approval(
        replace(approval, expires_at=NOW), current, as_of=NOW
    )
    assert PublicationRejection.INVALID_APPROVAL in check_publication_approval(
        replace(approval, decision="quarantine"), current, as_of=NOW
    )


def test_missing_fences_and_naive_time_are_rejected():
    approval, current = example_pair()
    assert PublicationRejection.INVALID_APPROVAL in check_publication_approval(
        replace(approval, claim_versions={}), current, as_of=NOW
    )
    with pytest.raises(ValueError, match="timezone-aware"):
        check_publication_approval(approval, current, as_of=NOW.replace(tzinfo=None))


def test_future_or_inverted_decision_time_is_rejected():
    approval, current = example_pair()
    assert PublicationRejection.FUTURE_DECISION in check_publication_approval(
        replace(approval, decided_at=NOW + timedelta(seconds=1)), current, as_of=NOW
    )
    assert PublicationRejection.INVALID_APPROVAL in check_publication_approval(
        replace(approval, expires_at=approval.decided_at), current, as_of=NOW
    )


def test_pinned_maps_cannot_change_after_approval_construction():
    approval, current = example_pair()
    versions = {"claim-1": 2}
    pinned = replace(approval, claim_versions=versions)
    versions["claim-1"] = 3
    assert pinned.claim_versions["claim-1"] == 2
    assert check_publication_approval(pinned, current, as_of=NOW) == ()


@pytest.mark.parametrize(
    "change",
    [
        {"identity_version": True},
        {"claim_versions": {"claim-1": True}},
        {"source_policy_versions": {"source-1": " "}},
        {"eligible_fields": ("name", "name")},
        {"eligible_fields": (" ",)},
        {"manifest_refs": ("manifest-1", "manifest-1")},
        {"policy_version": " "},
    ],
)
def test_malformed_approval_fields_fail_closed(change):
    approval, current = example_pair()
    assert PublicationRejection.INVALID_APPROVAL in check_publication_approval(
        replace(approval, **change), current, as_of=NOW
    )
