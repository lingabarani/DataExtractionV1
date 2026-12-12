"""Stage 7 search projections (PostgreSQL FTS/trigram), leads, and export ORM models."""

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
from sqlalchemy.dialects.postgresql import JSONB, TSVECTOR
from sqlalchemy.orm import Mapped, mapped_column

from packages.database.base import Base, TimestampMixin
from packages.database.domains import DatabaseDomain

_JSONType = JSON().with_variant(JSONB(), "postgresql")
_TSVectorType = Text().with_variant(TSVECTOR(), "postgresql")


class CompanySearchProjection(Base, TimestampMixin):
    """Customer-serving PostgreSQL FTS + pg_trgm search projection (zero OpenSearch)."""

    __tablename__ = "company_search_projections"
    __table_args__ = (
        UniqueConstraint("canonical_org_uuid", name="uq_srch_co_canon_org_uuid"),
        UniqueConstraint("canonical_org_id", name="uq_srch_co_canon_org_id"),
        Index("ix_srch_co_tenant", "tenant_id"),
        Index("ix_srch_co_geo", "country_code", "state_code", "city"),
        Index("ix_srch_co_industry_qual", "taxonomy_code", "quality_score"),
        Index("ix_srch_co_tsv_gin", "search_tsv", postgresql_using="gin"),
        Index(
            "ix_srch_co_name_trgm_gin",
            "canonical_name",
            postgresql_using="gin",
            postgresql_ops={"canonical_name": "gin_trgm_ops"},
        ),
        Index(
            "ix_srch_co_doc_trgm_gin",
            "search_document",
            postgresql_using="gin",
            postgresql_ops={"search_document": "gin_trgm_ops"},
        ),
        {"schema": DatabaseDomain.SEARCH_PROJECTIONS.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    canonical_org_uuid: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.IDENTITY_RESOLUTION.value}.canonical_organizations.id",
            name="fk_srch_co_canon_org_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    canonical_org_id: Mapped[str] = mapped_column(String(64), nullable=False)
    tenant_id: Mapped[str | None] = mapped_column(String(100), nullable=True)
    canonical_name: Mapped[str] = mapped_column(String(300), nullable=False)
    normalized_name: Mapped[str] = mapped_column(String(300), nullable=False)
    primary_domain: Mapped[str | None] = mapped_column(String(255), nullable=True)
    normalized_phone: Mapped[str | None] = mapped_column(String(64), nullable=True)
    country_code: Mapped[str | None] = mapped_column(String(8), nullable=True)
    state_code: Mapped[str | None] = mapped_column(String(32), nullable=True)
    city: Mapped[str | None] = mapped_column(String(150), nullable=True)
    postal_code: Mapped[str | None] = mapped_column(String(32), nullable=True)
    primary_industry: Mapped[str | None] = mapped_column(String(150), nullable=True)
    taxonomy_code: Mapped[str | None] = mapped_column(String(32), nullable=True)
    quality_score: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    approved_contacts_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    publication_version: Mapped[str] = mapped_column(String(64), nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    search_document: Mapped[str] = mapped_column(Text, nullable=False, default="")
    search_tsv: Mapped[str | None] = mapped_column(_TSVectorType, nullable=True)
    profile_json: Mapped[dict[str, Any]] = mapped_column(_JSONType, nullable=False, default=dict)
    projected_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )


class ContactSearchProjection(Base, TimestampMixin):
    """Searchable verified business contact projection excluding suppressed entries."""

    __tablename__ = "contact_search_projections"
    __table_args__ = (
        UniqueConstraint("business_contact_id", name="uq_srch_ct_bus_contact_id"),
        Index("ix_srch_ct_org_uuid", "canonical_org_uuid"),
        Index("ix_srch_ct_tenant", "tenant_id"),
        Index("ix_srch_ct_dept_type", "department", "contact_type"),
        Index("ix_srch_ct_suppressed", "is_suppressed"),
        Index(
            "ix_srch_ct_role_trgm_gin",
            "normalized_role",
            postgresql_using="gin",
            postgresql_ops={"normalized_role": "gin_trgm_ops"},
        ),
        Index(
            "ix_srch_ct_co_trgm_gin",
            "company_name",
            postgresql_using="gin",
            postgresql_ops={"company_name": "gin_trgm_ops"},
        ),
        {"schema": DatabaseDomain.SEARCH_PROJECTIONS.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    business_contact_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.CONTACT_INTELLIGENCE.value}.business_contacts.id",
            name="fk_srch_ct_bus_contact_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    canonical_org_uuid: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    canonical_org_id: Mapped[str] = mapped_column(String(64), nullable=False)
    tenant_id: Mapped[str | None] = mapped_column(String(100), nullable=True)
    company_name: Mapped[str] = mapped_column(String(300), nullable=False)
    contact_type: Mapped[str] = mapped_column(String(32), nullable=False)
    full_name: Mapped[str | None] = mapped_column(String(200), nullable=True)
    normalized_role: Mapped[str | None] = mapped_column(String(120), nullable=True)
    department: Mapped[str | None] = mapped_column(String(80), nullable=True)
    seniority_level: Mapped[str | None] = mapped_column(String(40), nullable=True)
    is_role_based: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    contact_value: Mapped[str] = mapped_column(String(320), nullable=False)
    country_code: Mapped[str | None] = mapped_column(String(8), nullable=True)
    validation_status: Mapped[str] = mapped_column(String(32), nullable=False)
    confidence_score: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    is_suppressed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)


class LeadList(Base, TimestampMixin):
    """Tenant-isolated saved B2B lead list."""

    __tablename__ = "lead_lists"
    __table_args__ = (
        UniqueConstraint("tenant_id", "name", name="uq_lead_lists_tenant_name"),
        Index("ix_lead_lists_tenant_id", "tenant_id"),
        {"schema": DatabaseDomain.SEARCH_PROJECTIONS.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[str] = mapped_column(String(100), nullable=False)
    name: Mapped[str] = mapped_column(String(160), nullable=False)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_by: Mapped[str] = mapped_column(String(120), nullable=False, default="customer")


class LeadListItem(Base, TimestampMixin):
    """Saved company/contact item inside a tenant-isolated lead list."""

    __tablename__ = "lead_items"
    __table_args__ = (
        UniqueConstraint("lead_list_id", "canonical_org_id", name="uq_lead_item_list_org"),
        Index("ix_lead_item_tenant_id", "tenant_id"),
        Index("ix_lead_item_status", "lead_status"),
        {"schema": DatabaseDomain.SEARCH_PROJECTIONS.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    lead_list_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.SEARCH_PROJECTIONS.value}.lead_lists.id",
            name="fk_lead_item_list_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    tenant_id: Mapped[str] = mapped_column(String(100), nullable=False)
    canonical_org_id: Mapped[str] = mapped_column(String(64), nullable=False)
    company_name: Mapped[str] = mapped_column(String(300), nullable=False)
    lead_status: Mapped[str] = mapped_column(String(32), nullable=False, default="new")
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)


class DataExportJob(Base, TimestampMixin):
    """Tenant-isolated dataset export job metadata."""

    __tablename__ = "data_exports"
    __table_args__ = (
        Index("ix_data_exports_tenant_id", "tenant_id"),
        Index("ix_data_exports_status", "status"),
        {"schema": DatabaseDomain.SEARCH_PROJECTIONS.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[str] = mapped_column(String(100), nullable=False)
    export_format: Mapped[str] = mapped_column(String(24), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="completed")
    row_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    file_path: Mapped[str] = mapped_column(String(500), nullable=False)
    sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    filter_json: Mapped[dict[str, Any]] = mapped_column(_JSONType, nullable=False, default=dict)
