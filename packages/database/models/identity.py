"""Stage 3 canonical organization, source link, and merge/unmerge history ORM models."""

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
    UniqueConstraint,
    Uuid,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from packages.database.base import Base, TimestampMixin
from packages.database.domains import DatabaseDomain

_JSONType = JSON().with_variant(JSONB(), "postgresql")


class CanonicalOrganization(Base, TimestampMixin):
    """Deduplicated canonical organization record created in Stage 3 entity resolution."""

    __tablename__ = "canonical_organizations"
    __table_args__ = (
        UniqueConstraint("canonical_org_id", name="uq_canon_org_external_id"),
        Index("ix_canon_org_norm_name", "normalized_name"),
        Index("ix_canon_org_domain", "primary_domain"),
        Index("ix_canon_org_phone", "normalized_phone"),
        Index("ix_canon_org_country_state", "country_code", "state_code"),
        Index("ix_canon_org_status", "status"),
        {"schema": DatabaseDomain.IDENTITY_RESOLUTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    canonical_org_id: Mapped[str] = mapped_column(String(64), nullable=False)
    canonical_name: Mapped[str] = mapped_column(String(300), nullable=False)
    normalized_name: Mapped[str] = mapped_column(String(300), nullable=False)
    primary_domain: Mapped[str | None] = mapped_column(String(255), nullable=True)
    normalized_phone: Mapped[str | None] = mapped_column(String(64), nullable=True)
    country_code: Mapped[str | None] = mapped_column(String(8), nullable=True)
    state_code: Mapped[str | None] = mapped_column(String(32), nullable=True)
    city: Mapped[str | None] = mapped_column(String(150), nullable=True)
    postal_code: Mapped[str | None] = mapped_column(String(32), nullable=True)
    normalized_address: Mapped[str | None] = mapped_column(String(400), nullable=True)
    primary_industry: Mapped[str | None] = mapped_column(String(150), nullable=True)
    taxonomy_code: Mapped[str | None] = mapped_column(String(32), nullable=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="active")
    merged_into_org_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.IDENTITY_RESOLUTION.value}.canonical_organizations.id",
            name="fk_canon_org_merged_into_id",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    source_count: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    confidence_score: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    resolution_version: Mapped[str] = mapped_column(String(50), nullable=False, default="3.0.0")
    attributes_json: Mapped[dict[str, Any]] = mapped_column(_JSONType, nullable=False, default=dict)


class OrganizationSourceLink(Base, TimestampMixin):
    """Links every source observation to a CanonicalOrganization without losing source IDs."""

    __tablename__ = "organization_source_links"
    __table_args__ = (
        UniqueConstraint("observation_id", name="uq_org_src_link_obs_id"),
        Index("ix_org_src_link_org_uuid", "canonical_org_uuid"),
        Index("ix_org_src_link_source_ext", "source_key", "external_record_id"),
        Index("ix_org_src_link_channel", "source_channel"),
        {"schema": DatabaseDomain.IDENTITY_RESOLUTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    canonical_org_uuid: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.IDENTITY_RESOLUTION.value}.canonical_organizations.id",
            name="fk_org_src_link_canon_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    observation_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id",
            name="fk_org_src_link_obs_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    enriched_observation_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.STAGING_EXTRACTION.value}.enriched_company_observations.id",
            name="fk_org_src_link_enr_id",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    source_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    source_key: Mapped[str] = mapped_column(String(100), nullable=False)
    source_channel: Mapped[str] = mapped_column(String(50), nullable=False)
    external_record_id: Mapped[str] = mapped_column(String(255), nullable=False)
    match_score: Mapped[float] = mapped_column(Float, nullable=False, default=1.0)
    match_method: Mapped[str] = mapped_column(String(80), nullable=False, default="singleton")
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)


class EntityMergeHistory(Base):
    """Immutable audit ledger of canonical cluster creation, merges, and unmerges."""

    __tablename__ = "entity_merge_history"
    __table_args__ = (
        Index("ix_merge_hist_target_org", "target_org_uuid"),
        Index("ix_merge_hist_obs_id", "observation_id"),
        Index("ix_merge_hist_operation", "operation"),
        {"schema": DatabaseDomain.IDENTITY_RESOLUTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    operation: Mapped[str] = mapped_column(String(32), nullable=False)
    target_org_uuid: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.IDENTITY_RESOLUTION.value}.canonical_organizations.id",
            name="fk_merge_hist_target_org_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    source_org_uuid: Mapped[uuid.UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    observation_id: Mapped[uuid.UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    source_key: Mapped[str | None] = mapped_column(String(100), nullable=True)
    external_record_id: Mapped[str | None] = mapped_column(String(255), nullable=True)
    match_score: Mapped[float | None] = mapped_column(Float, nullable=True)
    reason: Mapped[str] = mapped_column(String(300), nullable=False)
    actor: Mapped[str] = mapped_column(String(120), nullable=False, default="stage_3_identity")
    evidence_json: Mapped[dict[str, Any]] = mapped_column(_JSONType, nullable=False, default=dict)
    occurred_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )
