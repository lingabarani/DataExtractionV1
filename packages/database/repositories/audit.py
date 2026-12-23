"""Repositories for audit logs, field provenance, and privacy suppression."""

from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from sqlalchemy import select

from packages.database.models.audit import AuditEvent, FieldProvenance, SuppressionEntry
from packages.database.repositories.base import BaseRepository


class AuditProvenanceRepository(BaseRepository[AuditEvent]):
    """Audit logging and field-level lineage persistence."""

    model = AuditEvent

    def record_event(
        self,
        *,
        actor: str,
        action: str,
        resource_type: str,
        resource_id: str | None = None,
        tenant_id: str | None = None,
        correlation_id: str | None = None,
        metadata_json: dict[str, Any] | None = None,
    ) -> AuditEvent:
        event = AuditEvent(
            tenant_id=tenant_id,
            actor=actor,
            action=action,
            resource_type=resource_type,
            resource_id=resource_id,
            correlation_id=correlation_id,
            metadata_json=dict(metadata_json or {}),
        )
        return self.add(event)

    def record_provenance(
        self,
        *,
        entity_type: str,
        entity_id: str,
        field_name: str,
        source_key: str,
        observation_id: UUID | None = None,
        extraction_version: str = "1.0",
        confidence: float = 1.0,
    ) -> FieldProvenance:
        existing = self.session.scalar(
            select(FieldProvenance).where(
                FieldProvenance.entity_type == entity_type,
                FieldProvenance.entity_id == entity_id,
                FieldProvenance.field_name == field_name,
                FieldProvenance.source_key == source_key,
                FieldProvenance.extraction_version == extraction_version,
            )
        )
        if existing is not None:
            existing.observation_id = observation_id
            existing.confidence = confidence
            existing.observed_at = datetime.now(timezone.utc)
            self.session.flush()
            return existing

        prov = FieldProvenance(
            entity_type=entity_type,
            entity_id=entity_id,
            field_name=field_name,
            source_key=source_key,
            observation_id=observation_id,
            extraction_version=extraction_version,
            confidence=confidence,
        )
        self.session.add(prov)
        self.session.flush()
        return prov

    def list_provenance(self, *, entity_type: str, entity_id: str) -> list[FieldProvenance]:
        stmt = (
            select(FieldProvenance)
            .where(
                FieldProvenance.entity_type == entity_type,
                FieldProvenance.entity_id == entity_id,
            )
            .order_by(FieldProvenance.observed_at.desc())
        )
        return list(self.session.scalars(stmt).all())


class SuppressionRepository(BaseRepository[SuppressionEntry]):
    """Hashed privacy opt-out and suppression list persistence."""

    model = SuppressionEntry

    @staticmethod
    def hash_identifier(identifier: str) -> str:
        normalized = identifier.strip().lower()
        return hashlib.sha256(normalized.encode("utf-8")).hexdigest()

    def register_suppression(
        self,
        *,
        identifier: str,
        identifier_type: str,
        reason: str,
        tenant_id: str | None = None,
    ) -> SuppressionEntry:
        digest = self.hash_identifier(identifier)
        stmt = select(SuppressionEntry).where(
            SuppressionEntry.hashed_identifier == digest,
            SuppressionEntry.identifier_type == identifier_type,
        )
        existing = self.session.scalar(stmt)
        if existing is not None:
            existing.is_active = True
            existing.reason = reason
            existing.tenant_id = tenant_id
            self.session.flush()
            return existing

        entry = SuppressionEntry(
            tenant_id=tenant_id,
            hashed_identifier=digest,
            identifier_type=identifier_type,
            reason=reason,
            is_active=True,
        )
        return self.add(entry)

    def is_suppressed(self, *, identifier: str, identifier_type: str) -> bool:
        digest = self.hash_identifier(identifier)
        stmt = select(SuppressionEntry.id).where(
            SuppressionEntry.hashed_identifier == digest,
            SuppressionEntry.identifier_type == identifier_type,
            SuppressionEntry.is_active.is_(True),
        )
        return self.session.scalar(stmt) is not None
