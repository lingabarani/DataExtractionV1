"""Stage 1 source policy decision tests; no live collection is performed."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from dataextraction_discovery.public import (
    CollectionIntent,
    SourcePolicy,
    SourceStatus,
    authorize_collection,
)


NOW = datetime(2026, 12, 11, tzinfo=timezone.utc)


@pytest.fixture
def policy() -> SourcePolicy:
    return SourcePolicy(
        source_id="fixture-source",
        version="v1",
        status=SourceStatus.APPROVED,
        approval_reference="approved-policy-record",
        expires_at=NOW + timedelta(days=1),
        jurisdictions=frozenset({"US"}),
        methods=frozenset({"api"}),
        fields=frozenset({"business_name", "region"}),
        max_requests_per_run=5,
        max_bytes_per_run=1024,
        max_concurrency=2,
    )


@pytest.fixture
def intent() -> CollectionIntent:
    return CollectionIntent(
        source_id="fixture-source",
        policy_version="v1",
        jurisdiction="US",
        method="api",
        fields=frozenset({"business_name"}),
        requested_at=NOW,
        estimated_requests=2,
        estimated_bytes=512,
        concurrency=1,
    )


def test_only_explicit_current_approval_allows_intent(policy: SourcePolicy, intent: CollectionIntent):
    decision = authorize_collection(intent, policy, as_of=NOW)
    assert decision.allowed
    assert decision.reason == "approved"
    assert decision.policy_version == "v1"


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"status": SourceStatus.DRAFT}, "source_not_approved"),
        ({"status": SourceStatus.REVOKED}, "source_not_approved"),
        ({"approval_reference": None}, "source_not_approved"),
        ({"expires_at": None}, "approval_expired"),
        ({"expires_at": NOW}, "approval_expired"),
        ({"jurisdictions": frozenset()}, "jurisdiction_denied"),
        ({"methods": frozenset()}, "method_denied"),
        ({"fields": frozenset()}, "fields_denied"),
        ({"max_requests_per_run": 1}, "source_budget_exceeded"),
        ({"max_bytes_per_run": 511}, "source_budget_exceeded"),
        ({"max_concurrency": 0}, "source_budget_exceeded"),
    ],
)
def test_policy_denials(policy: SourcePolicy, intent: CollectionIntent, change: dict, reason: str):
    assert authorize_collection(intent, replace(policy, **change), as_of=NOW).reason == reason


def test_unknown_and_changed_source_fail_closed(policy: SourcePolicy, intent: CollectionIntent):
    assert authorize_collection(intent, None, as_of=NOW).reason == "source_unknown"
    assert authorize_collection(replace(intent, policy_version="v0"), policy, as_of=NOW).reason == "policy_changed"
    assert authorize_collection(replace(intent, source_id="other"), policy, as_of=NOW).reason == "source_mismatch"
    assert (
        authorize_collection(replace(intent, fields=frozenset({"private_contact"})), policy, as_of=NOW).reason
        == "fields_denied"
    )


def test_dispatch_time_cannot_be_bypassed_by_backdated_request(policy: SourcePolicy, intent: CollectionIntent):
    expired_dispatch = policy.expires_at + timedelta(seconds=1)
    assert authorize_collection(intent, policy, as_of=expired_dispatch).reason == "approval_expired"
    assert (
        authorize_collection(replace(intent, requested_at=NOW + timedelta(seconds=1)), policy, as_of=NOW).reason
        == "future_request"
    )
    with pytest.raises(ValueError, match="timezone-aware"):
        authorize_collection(intent, policy, as_of=datetime(2026, 12, 11))


def test_invalid_intents_rejected_before_policy_evaluation(intent: CollectionIntent):
    with pytest.raises(ValueError, match="fields"):
        replace(intent, fields=frozenset())
    with pytest.raises(ValueError, match="timezone"):
        replace(intent, requested_at=datetime(2026, 12, 11))
    with pytest.raises(ValueError, match="bounded"):
        replace(intent, estimated_requests=0)


def test_mutable_allowlists_and_blank_approval_are_rejected(policy: SourcePolicy, intent: CollectionIntent):
    with pytest.raises(ValueError, match="immutable"):
        replace(policy, fields={"business_name"})
    with pytest.raises(ValueError, match="immutable"):
        replace(intent, fields={"business_name"})
    with pytest.raises(ValueError, match="Approval reference"):
        replace(policy, approval_reference=" ")
