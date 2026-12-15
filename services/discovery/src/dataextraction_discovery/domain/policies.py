"""Fail-closed source authorization for Stage 1 collection intents."""

from __future__ import annotations

from datetime import datetime

from .source_models import CollectionDecision, CollectionIntent, SourcePolicy, SourceStatus


def authorize_collection(
    intent: CollectionIntent,
    policy: SourcePolicy | None,
    *,
    as_of: datetime,
) -> CollectionDecision:
    """Evaluate a single intent against current policy at dispatch time."""
    if not isinstance(as_of, datetime) or as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("Dispatch time must be timezone-aware")
    if policy is None:
        return CollectionDecision(False, "source_unknown", intent.source_id, intent.policy_version)

    def deny(reason: str) -> CollectionDecision:
        return CollectionDecision(False, reason, intent.source_id, policy.version)

    if policy.source_id != intent.source_id:
        return deny("source_mismatch")
    if policy.version != intent.policy_version:
        return deny("policy_changed")
    if intent.requested_at > as_of:
        return deny("future_request")
    if policy.status is not SourceStatus.APPROVED or not policy.approval_reference:
        return deny("source_not_approved")
    if policy.expires_at is None or as_of >= policy.expires_at:
        return deny("approval_expired")
    if intent.jurisdiction not in policy.jurisdictions:
        return deny("jurisdiction_denied")
    if intent.method not in policy.methods:
        return deny("method_denied")
    if not intent.fields.issubset(policy.fields):
        return deny("fields_denied")
    if (
        intent.estimated_requests > policy.max_requests_per_run
        or intent.estimated_bytes > policy.max_bytes_per_run
        or intent.concurrency > policy.max_concurrency
    ):
        return deny("source_budget_exceeded")
    return CollectionDecision(True, "approved", intent.source_id, policy.version)
