"""Stage 5 unified validation results and quarantine ORM models."""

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
    Integer,
    String,
    Text,
    UniqueConstraint,
    Uuid,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from packages.database.base import Base, TimestampMixin
from packages.database.domains import DatabaseDomain

_JSONType = JSON().with_variant(JSONB(), "postgresql")


class ValidationResult(Base, TimestampMixin):
    """Unified Stage 5 validation & quality gate decision per canonical organization."""

    __tablename__ = "validation_results"
    __table_args__ = (
        UniqueConstraint(
            "canonical_org_uuid",
            "validation_version",
            name="uq_val_res_org_ver",
        ),
        Index("ix_val_res_org_uuid", "canonical_org_uuid"),
        Index("ix_val_res_decision", "decision"),
        Index("ix_val_res_approved", "approved_for_publication"),
        Index("ix_val_res_run_id", "run_id"),
        {"schema": DatabaseDomain.VALIDATION_QUALITY.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    canonical_org_uuid: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.IDENTITY_RESOLUTION.value}.canonical_organizations.id",
            name="fk_val_res_canon_org_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    run_id: Mapped[str] = mapped_column(String(100), nullable=False)
    validation_version: Mapped[str] = mapped_column(String(50), nullable=False, default="5.0.0")
    decision: Mapped[str] = mapped_column(String(32), nullable=False, default="quarantined")
    approved_for_publication: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    quality_score: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    field_score: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    provenance_score: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    freshness_score: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    contact_score: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    duplicate_check_passed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    freshness_passed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    provenance_passed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    failed_rules_json: Mapped[list[str]] = mapped_column(_JSONType, nullable=False, default=list)
    warnings_json: Mapped[list[str]] = mapped_column(_JSONType, nullable=False, default=list)
    field_checks_json: Mapped[dict[str, Any]] = mapped_column(
        _JSONType, nullable=False, default=dict
    )
    duplicate_conflicts_json: Mapped[list[dict[str, Any]]] = mapped_column(
        _JSONType, nullable=False, default=list
    )
    revalidation_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    validated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )


class QuarantineRecord(Base, TimestampMixin):
    """Records of quarantined or rejected entities pending correction and revalidation."""

    __tablename__ = "quarantine_records"
    __table_args__ = (
        UniqueConstraint("canonical_org_uuid", name="uq_quarantine_org_uuid"),
        Index("ix_quarantine_status", "status"),
        Index("ix_quarantine_reason", "quarantine_reason"),
        {"schema": DatabaseDomain.VALIDATION_QUALITY.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    canonical_org_uuid: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.IDENTITY_RESOLUTION.value}.canonical_organizations.id",
            name="fk_quarantine_canon_org_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    validation_result_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.VALIDATION_QUALITY.value}.validation_results.id",
            name="fk_quarantine_val_res_id",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    quarantine_reason: Mapped[str] = mapped_column(String(160), nullable=False)
    severity: Mapped[str] = mapped_column(String(32), nullable=False, default="high")
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="quarantined")
    failed_rules_json: Mapped[list[str]] = mapped_column(_JSONType, nullable=False, default=list)
    quarantine_artifact_uri: Mapped[str | None] = mapped_column(String(500), nullable=True)
    revalidation_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    quarantined_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    resolution_notes: Mapped[str | None] = mapped_column(Text, nullable=True)
