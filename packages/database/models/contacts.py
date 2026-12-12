"""Stage 4 business contact intelligence and verification ORM model."""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy import (
    JSON,
    Boolean,
    Float,
    ForeignKey,
    Index,
    String,
    UniqueConstraint,
    Uuid,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from packages.database.base import Base, TimestampMixin
from packages.database.domains import DatabaseDomain

_JSONType = JSON().with_variant(JSONB(), "postgresql")


class BusinessContact(Base, TimestampMixin):
    """Verified, privacy-screened public business contact linked to a canonical organization."""

    __tablename__ = "business_contacts"
    __table_args__ = (
        UniqueConstraint("contact_key", name="uq_bus_contact_key"),
        UniqueConstraint(
            "canonical_org_uuid",
            "contact_type",
            "normalized_value",
            name="uq_bus_contact_org_type_val",
        ),
        Index("ix_bus_contact_org_uuid", "canonical_org_uuid"),
        Index("ix_bus_contact_val_hash", "value_sha256"),
        Index("ix_bus_contact_type_status", "contact_type", "validation_status"),
        Index("ix_bus_contact_suppressed", "is_suppressed"),
        Index("ix_bus_contact_email_domain", "email_domain"),
        Index("ix_bus_contact_run_id", "run_id"),
        {"schema": DatabaseDomain.CONTACT_INTELLIGENCE.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    canonical_org_uuid: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.IDENTITY_RESOLUTION.value}.canonical_organizations.id",
            name="fk_bus_contact_canon_org_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    source_observation_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id",
            name="fk_bus_contact_raw_obs_id",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    enriched_observation_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.STAGING_EXTRACTION.value}.enriched_company_observations.id",
            name="fk_bus_contact_enr_obs_id",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    contact_key: Mapped[str] = mapped_column(String(64), nullable=False)
    contact_type: Mapped[str] = mapped_column(String(32), nullable=False)
    full_name: Mapped[str | None] = mapped_column(String(200), nullable=True)
    raw_role_title: Mapped[str | None] = mapped_column(String(200), nullable=True)
    normalized_role: Mapped[str | None] = mapped_column(String(120), nullable=True)
    department: Mapped[str | None] = mapped_column(String(80), nullable=True)
    seniority_level: Mapped[str | None] = mapped_column(String(40), nullable=True)
    is_role_based_contact: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    raw_value: Mapped[str | None] = mapped_column(String(320), nullable=True)
    normalized_value: Mapped[str] = mapped_column(String(320), nullable=False)
    value_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    email_domain: Mapped[str | None] = mapped_column(String(255), nullable=True)
    domain_matches_org: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    syntax_valid: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    mx_valid: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    validation_status: Mapped[str] = mapped_column(
        String(32), nullable=False, default="unverified"
    )
    validation_method: Mapped[str] = mapped_column(String(64), nullable=False, default="none")
    phone_country_code: Mapped[str | None] = mapped_column(String(8), nullable=True)
    confidence_score: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    is_public_business_contact: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True
    )
    is_suppressed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    suppression_reason: Mapped[str | None] = mapped_column(String(120), nullable=True)
    source_url: Mapped[str | None] = mapped_column(String(500), nullable=True)
    source_key: Mapped[str | None] = mapped_column(String(100), nullable=True)
    extraction_version: Mapped[str] = mapped_column(String(50), nullable=False, default="4.0.0")
    run_id: Mapped[str | None] = mapped_column(String(100), nullable=True)
    metadata_json: Mapped[dict[str, Any]] = mapped_column(_JSONType, nullable=False, default=dict)
