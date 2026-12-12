"""Source registry and approved source policy ORM models."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    JSON,
    Boolean,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    String,
    Text,
    UniqueConstraint,
    Uuid,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship

from packages.database.base import Base, TimestampMixin
from packages.database.domains import DatabaseDomain

_JSONType = JSON().with_variant(JSONB(), "postgresql")


class SourceDefinition(Base, TimestampMixin):
    """Registered data collection source with independent configuration and attribution."""

    __tablename__ = "sources"
    __table_args__ = (
        UniqueConstraint("source_key", name="uq_sources_source_key"),
        {"schema": DatabaseDomain.SOURCE_REGISTRY.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    source_key: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    display_name: Mapped[str] = mapped_column(String(200), nullable=False)
    channel: Mapped[str] = mapped_column(String(50), nullable=False, index=True)
    connector_class: Mapped[str] = mapped_column(String(200), nullable=False)
    country_scope: Mapped[list[str]] = mapped_column(_JSONType, nullable=False, default=list)
    base_url: Mapped[str | None] = mapped_column(String(500), nullable=True)
    auth_mode: Mapped[str] = mapped_column(String(50), nullable=False, default="none")
    rate_limit_rps: Mapped[float] = mapped_column(Float, nullable=False, default=1.0)
    license_name: Mapped[str] = mapped_column(String(200), nullable=False, default="Public")
    attribution_text: Mapped[str | None] = mapped_column(Text, nullable=True)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    config_json: Mapped[dict[str, Any]] = mapped_column(_JSONType, nullable=False, default=dict)

    policies: Mapped[list[SourcePolicy]] = relationship(
        back_populates="source",
        cascade="all, delete-orphan",
        order_by="SourcePolicy.created_at.desc()",
    )


class SourcePolicy(Base, TimestampMixin):
    """Usage, retention, and authorization policy attached to a registered source."""

    __tablename__ = "source_policies"
    __table_args__ = (
        UniqueConstraint("source_id", "policy_version", name="uq_source_policies_source_version"),
        {"schema": DatabaseDomain.SOURCE_REGISTRY.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    source_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(f"{DatabaseDomain.SOURCE_REGISTRY.value}.sources.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    policy_version: Mapped[str] = mapped_column(String(40), nullable=False, default="v1")
    approved: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    approved_by: Mapped[str | None] = mapped_column(String(120), nullable=True)
    approved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    allowed_countries: Mapped[list[str]] = mapped_column(_JSONType, nullable=False, default=list)
    retention_days: Mapped[int] = mapped_column(Integer, nullable=False, default=365)
    allow_live_collection: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    robots_required: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)

    source: Mapped[SourceDefinition] = relationship(back_populates="policies")
