"""Stage 2 crawl evidence and enriched company observation ORM models."""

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
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    Uuid,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from packages.database.base import Base, TimestampMixin
from packages.database.domains import DatabaseDomain

_JSONType = JSON().with_variant(JSONB(), "postgresql")


class WebsiteCrawlEvidence(Base, TimestampMixin):
    """Immutable crawled page evidence linked back to a Stage 1 raw observation."""

    __tablename__ = "crawl_evidence"
    __table_args__ = (
        UniqueConstraint(
            "observation_id",
            "content_sha256",
            "extraction_version",
            name="uq_crawl_evidence_obs_hash_ver",
        ),
        Index("ix_crawl_evidence_domain", "domain"),
        {"schema": DatabaseDomain.STAGING_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    observation_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id",
            name="fk_crawl_evidence_obs_id",
            ondelete="CASCADE",
        ),
        nullable=False,
        index=True,
    )
    source_key: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    target_url: Mapped[str] = mapped_column(String(500), nullable=False)
    final_url: Mapped[str] = mapped_column(String(500), nullable=False)
    domain: Mapped[str] = mapped_column(String(255), nullable=False)
    http_status: Mapped[int] = mapped_column(Integer, nullable=False)
    content_type: Mapped[str | None] = mapped_column(String(120), nullable=True)
    content_sha256: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    robots_allowed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    raw_storage_uri: Mapped[str | None] = mapped_column(String(500), nullable=True)
    extracted_text_preview: Mapped[str] = mapped_column(Text, nullable=False, default="")
    extraction_version: Mapped[str] = mapped_column(String(50), nullable=False, default="2.0.0")
    evidence_json: Mapped[dict[str, Any]] = mapped_column(_JSONType, nullable=False, default=dict)


class EnrichedCompanyObservation(Base, TimestampMixin):
    """Source-observation-scoped Stage 2 enriched profile preserving provenance and versions."""

    __tablename__ = "enriched_company_observations"
    __table_args__ = (
        Index(
            "uq_enriched_obs_legacy_version",
            "observation_id",
            "extraction_version",
            unique=True,
            postgresql_where=text("organization_id IS NULL"),
            sqlite_where=text("organization_id IS NULL"),
        ),
        Index(
            "uq_enriched_org_version",
            "organization_id",
            "extraction_version",
            unique=True,
            postgresql_where=text("organization_id IS NOT NULL"),
            sqlite_where=text("organization_id IS NOT NULL"),
        ),
        Index("ix_enriched_obs_channel_domain", "source_channel", "canonical_domain"),
        Index("ix_enriched_obs_observation_id", "observation_id"),
        Index("ix_enriched_obs_organization_id", "organization_id"),
        Index("ix_enriched_obs_crawl_evidence_id", "crawl_evidence_id"),
        Index("ix_enriched_obs_source_key", "source_key"),
        Index("ix_enriched_obs_source_channel", "source_channel"),
        Index("ix_enriched_obs_run_id", "run_id"),
        Index("ix_enriched_obs_canonical_domain", "canonical_domain"),
        Index("ix_enriched_obs_taxonomy_code", "taxonomy_code"),
        {"schema": DatabaseDomain.STAGING_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    observation_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id",
            name="fk_enriched_obs_raw_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    organization_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.gmaps_discovered_businesses.id",
            name="fk_enriched_obs_org_id",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    crawl_evidence_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.STAGING_EXTRACTION.value}.crawl_evidence.id",
            name="fk_enriched_obs_crawl_id",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    source_key: Mapped[str] = mapped_column(String(100), nullable=False)
    source_channel: Mapped[str] = mapped_column(String(50), nullable=False)
    run_id: Mapped[str] = mapped_column(String(100), nullable=False)
    extraction_version: Mapped[str] = mapped_column(String(50), nullable=False, default="2.0.0")
    llm_model: Mapped[str | None] = mapped_column(String(120), nullable=True)
    prompt_version: Mapped[str | None] = mapped_column(String(80), nullable=True)
    canonical_domain: Mapped[str | None] = mapped_column(String(255), nullable=True)
    website_url: Mapped[str | None] = mapped_column(String(500), nullable=True)
    website_verified: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    company_name: Mapped[str | None] = mapped_column(String(300), nullable=True)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    primary_industry: Mapped[str | None] = mapped_column(String(150), nullable=True)
    taxonomy_code: Mapped[str | None] = mapped_column(String(32), nullable=True)
    taxonomy_system: Mapped[str | None] = mapped_column(String(32), nullable=True)
    sub_industries_json: Mapped[list[str]] = mapped_column(_JSONType, nullable=False, default=list)
    tech_stack_json: Mapped[list[str]] = mapped_column(_JSONType, nullable=False, default=list)
    leadership_cues_json: Mapped[list[dict[str, Any]]] = mapped_column(
        _JSONType, nullable=False, default=list
    )
    business_contacts_json: Mapped[list[dict[str, Any]]] = mapped_column(
        _JSONType, nullable=False, default=list
    )
    overall_confidence: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    field_confidences_json: Mapped[dict[str, float]] = mapped_column(
        _JSONType, nullable=False, default=dict
    )
    enriched_payload_json: Mapped[dict[str, Any]] = mapped_column(
        _JSONType, nullable=False, default=dict
    )


class Stage2SearchQuery(Base, TimestampMixin):
    """Query-level SearXNG checkpoint and execution ledger scoped by organization_id."""

    __tablename__ = "stage2_search_queries"
    __table_args__ = (
        UniqueConstraint("organization_id", "query_id", name="uq_s2_sq_org_qid"),
        Index("ix_s2_sq_org_status", "organization_id", "execution_status"),
        Index("ix_s2_sq_run_id", "run_id"),
        {"schema": DatabaseDomain.STAGING_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    organization_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.gmaps_discovered_businesses.id",
            name="fk_s2_sq_org_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    raw_observation_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id",
            name="fk_s2_sq_raw_obs_id",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    run_id: Mapped[str] = mapped_column(String(100), nullable=False)
    query_id: Mapped[str] = mapped_column(String(64), nullable=False)
    query_category: Mapped[str] = mapped_column(String(64), nullable=False)
    query_text: Mapped[str] = mapped_column(Text, nullable=False)
    priority: Mapped[int] = mapped_column(Integer, nullable=False, default=5)
    country: Mapped[str] = mapped_column(String(8), nullable=False)
    language: Mapped[str] = mapped_column(String(8), nullable=False, default="en")
    execution_status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    result_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    executed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class Stage2SearchResult(Base, TimestampMixin):
    """Deduplicated search discovery evidence per organization (separate from verified intelligence)."""

    __tablename__ = "stage2_search_results"
    __table_args__ = (
        UniqueConstraint("organization_id", "url_sha256", name="uq_s2_sr_org_urlhash"),
        Index("ix_s2_sr_org_class", "organization_id", "result_class"),
        Index("ix_s2_sr_domain", "domain"),
        {"schema": DatabaseDomain.STAGING_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    organization_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.gmaps_discovered_businesses.id",
            name="fk_s2_sr_org_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    normalized_url: Mapped[str] = mapped_column(String(1000), nullable=False)
    url_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    domain: Mapped[str] = mapped_column(String(255), nullable=False)
    result_class: Mapped[str] = mapped_column(String(48), nullable=False, default="third_party_mention")
    title: Mapped[str] = mapped_column(String(500), nullable=False, default="")
    snippet: Mapped[str] = mapped_column(Text, nullable=False, default="")
    engine: Mapped[str | None] = mapped_column(String(80), nullable=True)
    http_verified: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    metadata_json: Mapped[dict[str, Any]] = mapped_column(_JSONType, nullable=False, default=dict)


class Stage2QueryResultLink(Base, TimestampMixin):
    """Many-to-many association linking deduplicated search URLs to all matching queries."""

    __tablename__ = "stage2_query_result_links"
    __table_args__ = (
        UniqueConstraint("query_record_id", "result_record_id", name="uq_s2_qrl_q_r"),
        Index("ix_s2_qrl_result_id", "result_record_id"),
        {"schema": DatabaseDomain.STAGING_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    query_record_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.STAGING_EXTRACTION.value}.stage2_search_queries.id",
            name="fk_s2_qrl_query_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    result_record_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.STAGING_EXTRACTION.value}.stage2_search_results.id",
            name="fk_s2_qrl_result_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    query_category: Mapped[str] = mapped_column(String(64), nullable=False)
    rank: Mapped[int] = mapped_column(Integer, nullable=False, default=1)


class Stage2OrganizationCheckpoint(Base, TimestampMixin):
    """Organization-level Stage 2 completion & resume checkpoint."""

    __tablename__ = "stage2_organization_checkpoints"
    __table_args__ = (
        UniqueConstraint("organization_id", "extraction_version", name="uq_s2_org_chk_ver"),
        Index("ix_s2_org_chk_status", "status"),
        Index("ix_s2_org_chk_run_id", "run_id"),
        {"schema": DatabaseDomain.STAGING_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    organization_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.gmaps_discovered_businesses.id",
            name="fk_s2_org_chk_org_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    raw_observation_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id",
            name="fk_s2_org_chk_raw_obs_id",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    extraction_version: Mapped[str] = mapped_column(String(50), nullable=False, default="2.0.0")
    run_id: Mapped[str] = mapped_column(String(100), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
    queries_total: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    queries_completed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    queries_failed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    results_discovered: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    website_verified: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    crawl_status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
    extraction_status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
