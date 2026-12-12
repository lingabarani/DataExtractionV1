"""Repository for Stage 4 BusinessContact persistence and suppression updates."""

from __future__ import annotations

import hashlib
from typing import Any
from uuid import UUID

from sqlalchemy import select

from packages.database.models.contacts import BusinessContact
from packages.database.repositories.base import BaseRepository


def build_contact_key(canonical_org_uuid: UUID, contact_type: str, normalized_value: str) -> str:
    """Compute a deterministic key identifying a contact channel for one canonical org."""
    payload = f"{canonical_org_uuid}|{contact_type.strip().lower()}|{normalized_value.strip().lower()}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


class ContactIntelligenceRepository(BaseRepository[BusinessContact]):
    """CRUD and suppression queries for public business contacts."""

    model = BusinessContact

    def get_by_contact_key(self, contact_key: str) -> BusinessContact | None:
        stmt = select(BusinessContact).where(BusinessContact.contact_key == contact_key)
        return self.session.scalar(stmt)

    def list_for_org(
        self,
        canonical_org_uuid: UUID,
        *,
        include_suppressed: bool = False,
    ) -> list[BusinessContact]:
        stmt = select(BusinessContact).where(
            BusinessContact.canonical_org_uuid == canonical_org_uuid
        )
        if not include_suppressed:
            stmt = stmt.where(BusinessContact.is_suppressed.is_(False))
        stmt = stmt.order_by(BusinessContact.confidence_score.desc(), BusinessContact.created_at.asc())
        return list(self.session.scalars(stmt).all())

    def find_by_value_hash(self, value_sha256: str) -> list[BusinessContact]:
        stmt = select(BusinessContact).where(BusinessContact.value_sha256 == value_sha256)
        return list(self.session.scalars(stmt).all())

    def find_by_email_domain(self, email_domain: str) -> list[BusinessContact]:
        stmt = select(BusinessContact).where(
            BusinessContact.email_domain == email_domain.strip().lower()
        )
        return list(self.session.scalars(stmt).all())

    def upsert_contact(
        self,
        *,
        canonical_org_uuid: UUID,
        contact_type: str,
        normalized_value: str,
        value_sha256: str,
        raw_value: str | None = None,
        source_observation_id: UUID | None = None,
        enriched_observation_id: UUID | None = None,
        full_name: str | None = None,
        raw_role_title: str | None = None,
        normalized_role: str | None = None,
        department: str | None = None,
        seniority_level: str | None = None,
        is_role_based_contact: bool = False,
        email_domain: str | None = None,
        domain_matches_org: bool = False,
        syntax_valid: bool = False,
        mx_valid: bool | None = None,
        validation_status: str = "unverified",
        validation_method: str = "none",
        phone_country_code: str | None = None,
        confidence_score: float = 0.0,
        is_public_business_contact: bool = True,
        is_suppressed: bool = False,
        suppression_reason: str | None = None,
        source_url: str | None = None,
        source_key: str | None = None,
        extraction_version: str = "4.0.0",
        run_id: str | None = None,
        metadata_json: dict[str, Any] | None = None,
    ) -> BusinessContact:
        key = build_contact_key(canonical_org_uuid, contact_type, normalized_value)
        existing = self.get_by_contact_key(key)
        if existing is None:
            existing = self.session.scalar(
                select(BusinessContact).where(
                    BusinessContact.canonical_org_uuid == canonical_org_uuid,
                    BusinessContact.contact_type == contact_type,
                    BusinessContact.normalized_value == normalized_value,
                )
            )
        if existing is not None:
            existing.source_observation_id = source_observation_id or existing.source_observation_id
            existing.enriched_observation_id = (
                enriched_observation_id or existing.enriched_observation_id
            )
            existing.full_name = full_name or existing.full_name
            existing.raw_role_title = raw_role_title or existing.raw_role_title
            existing.normalized_role = normalized_role or existing.normalized_role
            existing.department = department or existing.department
            existing.seniority_level = seniority_level or existing.seniority_level
            existing.is_role_based_contact = is_role_based_contact
            existing.raw_value = raw_value or existing.raw_value
            existing.value_sha256 = value_sha256
            existing.email_domain = email_domain
            existing.domain_matches_org = domain_matches_org
            existing.syntax_valid = syntax_valid
            existing.mx_valid = mx_valid
            existing.validation_status = validation_status
            existing.validation_method = validation_method
            existing.phone_country_code = phone_country_code
            existing.confidence_score = max(existing.confidence_score, confidence_score)
            existing.is_public_business_contact = is_public_business_contact
            if is_suppressed:
                existing.is_suppressed = True
                existing.suppression_reason = suppression_reason
            existing.source_url = source_url or existing.source_url
            existing.source_key = source_key or existing.source_key
            existing.extraction_version = extraction_version
            existing.run_id = run_id or existing.run_id
            existing.metadata_json = dict(metadata_json or existing.metadata_json or {})
            self.session.flush()
            return existing

        row = BusinessContact(
            canonical_org_uuid=canonical_org_uuid,
            source_observation_id=source_observation_id,
            enriched_observation_id=enriched_observation_id,
            contact_key=key,
            contact_type=contact_type,
            full_name=full_name,
            raw_role_title=raw_role_title,
            normalized_role=normalized_role,
            department=department,
            seniority_level=seniority_level,
            is_role_based_contact=is_role_based_contact,
            raw_value=raw_value,
            normalized_value=normalized_value,
            value_sha256=value_sha256,
            email_domain=email_domain,
            domain_matches_org=domain_matches_org,
            syntax_valid=syntax_valid,
            mx_valid=mx_valid,
            validation_status=validation_status,
            validation_method=validation_method,
            phone_country_code=phone_country_code,
            confidence_score=confidence_score,
            is_public_business_contact=is_public_business_contact,
            is_suppressed=is_suppressed,
            suppression_reason=suppression_reason,
            source_url=source_url,
            source_key=source_key,
            extraction_version=extraction_version,
            run_id=run_id,
            metadata_json=dict(metadata_json or {}),
        )
        return self.add(row)

    def redact_and_suppress(
        self,
        contact: BusinessContact,
        *,
        reason: str,
    ) -> BusinessContact:
        """Mask contact PII and mark row as suppressed without violating uniqueness constraints."""
        contact.is_suppressed = True
        contact.suppression_reason = reason
        contact.validation_status = "suppressed"
        contact.raw_value = "[SUPPRESSED]"
        contact.normalized_value = f"[SUPPRESSED]:{contact.contact_key[:16]}"
        contact.full_name = "[SUPPRESSED]" if contact.full_name else None
        contact.confidence_score = 0.0
        self.session.flush()
        return contact
