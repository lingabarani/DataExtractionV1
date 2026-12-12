"""Audit events, field-level provenance, and privacy suppression ORM models."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import (
    JSON,
    Boolean,
    DateTime,
    Float,
    ForeignKey,
    Index,
    String,
    UniqueConstraint,
    Uuid,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from packages.database.base import Base, TimestampMixin
from packages.database.domains import DatabaseDomain

_JSONType = JSON().with_variant(JSONB(), "postgresql")


class AuditEvent(Base):
    """Immutable audit log of system, operator, and tenant actions."""

    __tablename__ = "audit_events"
    __table_args__ = (
        Index("ix_audit_events_tenant_occurred", "tenant_id", "occurred_at"),
        {"schema": DatabaseDomain.AUDIT_COMPLIANCE.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[str | None] = mapped_column(String(100), nullable=True, index=True)
    actor: Mapped[str] = mapped_column(String(150), nullable=False)
    action: Mapped[str] = mapped_column(String(120), nullable=False, index=True)
    resource_type: Mapped[str] = mapped_column(String(100), nullable=False)
    resource_id: Mapped[str | None] = mapped_column(String(255), nullable=True)
    correlation_id: Mapped[str | None] = mapped_column(String(120), nullable=True, index=True)
    metadata_json: Mapped[dict[str, Any]] = mapped_column(_JSONType, nullable=False, default=dict)
    occurred_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )


class FieldProvenance(Base):
    """Field-level lineage linking extracted values back to raw observations."""

    __tablename__ = "field_provenance"
    __table_args__ = (
        Index("ix_field_provenance_entity", "entity_type", "entity_id", "field_name"),
        {"schema": DatabaseDomain.AUDIT_COMPLIANCE.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    entity_type: Mapped[str] = mapped_column(String(64), nullable=False)
    entity_id: Mapped[str] = mapped_column(String(255), nullable=False)
    field_name: Mapped[str] = mapped_column(String(120), nullable=False)
    source_key: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    observation_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    extraction_version: Mapped[str] = mapped_column(String(50), nullable=False, default="1.0")
    confidence: Mapped[float] = mapped_column(Float, nullable=False, default=1.0)
    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )


class SuppressionEntry(Base, TimestampMixin):
    """Privacy opt-out and suppression registry using hashed identifiers."""

    __tablename__ = "suppression_entries"
    __table_args__ = (
        UniqueConstraint("hashed_identifier", "identifier_type", name="uq_suppression_hash_type"),
        Index("ix_suppression_active_hash", "hashed_identifier", "is_active"),
        {"schema": DatabaseDomain.AUDIT_COMPLIANCE.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[str | None] = mapped_column(String(100), nullable=True, index=True)
    hashed_identifier: Mapped[str] = mapped_column(String(64), nullable=False)
    identifier_type: Mapped[str] = mapped_column(String(50), nullable=False)
    reason: Mapped[str] = mapped_column(String(120), nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    requested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )
