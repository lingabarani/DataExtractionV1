"""Stage 4 privacy gating, suppression enforcement, and PII-safe hashing."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

from sqlalchemy.orm import Session

from packages.agents.stage_4_contacts.role_classifier import RoleClassification
from packages.database.repositories import (
    AuditProvenanceRepository,
    ContactIntelligenceRepository,
    SuppressionRepository,
)


def hash_contact_value(value: str) -> str:
    """Compute canonical SHA-256 hash matching SuppressionRepository normalization."""
    return SuppressionRepository.hash_identifier(value)


def redact_contact_preview(value: str) -> str:
    """Return a non-reversible masked digest preview safe for logs and audit metadata."""
    digest = hashlib.sha256(value.strip().lower().encode("utf-8")).hexdigest()[:12]
    return f"sha256:{digest}"


@dataclass(frozen=True)
class PrivacyDecision:
    """Result of corporate privacy and suppression policy evaluation."""

    allowed: bool
    status: str  # "approved" | "suppressed" | "rejected_privacy"
    reason: str
    value_sha256: str


class PrivacyPolicyEngine:
    """Enforces suppression opt-outs and blocks unauthorized personal contact ingestion."""

    def evaluate_contact_privacy(
        self,
        session: Session,
        *,
        contact_type: str,
        normalized_value: str,
        email_domain: str | None = None,
        domain_matches_org: bool = False,
        is_free_webmail: bool = False,
        role_classification: RoleClassification | None = None,
        is_public_disclosure: bool = True,
        flagged_personal_private: bool = False,
    ) -> PrivacyDecision:
        value_hash = hash_contact_value(normalized_value)
        suppressions = SuppressionRepository(session)

        if contact_type in {"email", "phone"} and suppressions.is_suppressed(
            identifier=normalized_value,
            identifier_type=contact_type,
        ):
            return PrivacyDecision(
                allowed=False,
                status="suppressed",
                reason=f"suppressed_{contact_type}",
                value_sha256=value_hash,
            )

        if email_domain and suppressions.is_suppressed(
            identifier=email_domain,
            identifier_type="domain",
        ):
            return PrivacyDecision(
                allowed=False,
                status="suppressed",
                reason="suppressed_domain",
                value_sha256=value_hash,
            )

        if flagged_personal_private or not is_public_disclosure:
            return PrivacyDecision(
                allowed=False,
                status="rejected_privacy",
                reason="unauthorized_personal_data",
                value_sha256=value_hash,
            )

        if contact_type == "email" and is_free_webmail and not domain_matches_org:
            is_corporate_desk = bool(role_classification and role_classification.is_role_based)
            if not is_corporate_desk:
                return PrivacyDecision(
                    allowed=False,
                    status="rejected_privacy",
                    reason="unverified_personal_webmail",
                    value_sha256=value_hash,
                )

        return PrivacyDecision(
            allowed=True,
            status="approved",
            reason="public_business_contact",
            value_sha256=value_hash,
        )

    def register_and_apply_suppression(
        self,
        session: Session,
        *,
        identifier: str,
        identifier_type: str,
        reason: str,
        tenant_id: str | None = None,
        actor: str = "stage_4_privacy",
    ) -> int:
        """Persist opt-out entry and redact any already stored BusinessContact rows."""
        suppressions = SuppressionRepository(session)
        suppressions.register_suppression(
            identifier=identifier,
            identifier_type=identifier_type,
            reason=reason,
            tenant_id=tenant_id,
        )

        contacts_repo = ContactIntelligenceRepository(session)
        impacted = 0
        if identifier_type in {"email", "phone"}:
            digest = hash_contact_value(identifier)
            matches = contacts_repo.find_by_value_hash(digest)
            for row in matches:
                contacts_repo.redact_and_suppress(row, reason=reason)
                impacted += 1
        elif identifier_type == "domain":
            matches = contacts_repo.find_by_email_domain(identifier)
            for row in matches:
                contacts_repo.redact_and_suppress(row, reason=reason)
                impacted += 1

        AuditProvenanceRepository(session).record_event(
            actor=actor,
            action="suppression_registered",
            resource_type="suppression_entry",
            resource_id=redact_contact_preview(identifier),
            tenant_id=tenant_id,
            metadata_json={
                "identifier_type": identifier_type,
                "reason": reason,
                "impacted_contacts": impacted,
            },
        )
        return impacted
