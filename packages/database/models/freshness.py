"""Continuous freshness monitoring and change intelligence ORM models."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import (
    JSON,
    Boolean,
    DateTime,
    ForeignKey,
    Index,
    Integer,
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


class FreshnessMonitorPolicy(Base, TimestampMixin):
    """Scheduled freshness monitoring state per published canonical organization."""

    __tablename__ = "freshness_monitors"
    __table_args__ = (
        UniqueConstraint("canonical_org_uuid", name="uq_fresh_mon_canon_org_uuid"),
        Index("ix_fresh_mon_status", "staleness_status"),
        Index("ix_fresh_mon_next_recheck", "next_recheck_at"),
        {"schema": DatabaseDomain.FRESHNESS_OPS.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    canonical_org_uuid: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.IDENTITY_RESOLUTION.value}.canonical_organizations.id",
            name="fk_fresh_mon_canon_org_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    canonical_org_id: Mapped[str] = mapped_column(String(64), nullable=False)
    refresh_interval_days: Mapped[int] = mapped_column(Integer, nullable=False, default=30)
    staleness_status: Mapped[str] = mapped_column(String(32), nullable=False, default="fresh")
    last_snapshot_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    last_checked_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )
    next_recheck_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )
    recheck_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)


class ChangeDetectionEvent(Base):
    """Field-level change event detected outside the batch pipeline triggers controlled updates."""

    __tablename__ = "change_events"
    __table_args__ = (
        Index("ix_chg_evt_org_uuid", "canonical_org_uuid"),
        Index("ix_chg_evt_detected", "detected_at"),
        Index("ix_chg_evt_revalidated", "revalidation_triggered"),
        {"schema": DatabaseDomain.FRESHNESS_OPS.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    canonical_org_uuid: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.IDENTITY_RESOLUTION.value}.canonical_organizations.id",
            name="fk_chg_evt_canon_org_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    canonical_org_id: Mapped[str] = mapped_column(String(64), nullable=False)
    change_type: Mapped[str] = mapped_column(String(64), nullable=False)
    severity: Mapped[str] = mapped_column(String(24), nullable=False, default="medium")
    changed_fields_json: Mapped[list[dict[str, Any]]] = mapped_column(
        _JSONType, nullable=False, default=list
    )
    revalidation_triggered: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    republished_version: Mapped[str | None] = mapped_column(String(64), nullable=True)
    detected_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )
