"""Phase 9 Stage 2 tables: crawl_evidence and enriched_company_observations.

Revision ID: 0002_phase9_enrichment
Revises: 0001_phase5_foundation
Create Date: 2026-12-09
"""

from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

from packages.database.domains import DatabaseDomain

revision: str = "0002_phase9_enrichment"
down_revision: Union[str, Sequence[str], None] = "0001_phase5_foundation"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_JSONType = sa.JSON().with_variant(postgresql.JSONB(astext_type=sa.Text()), "postgresql")


def upgrade() -> None:
    op.create_table(
        "crawl_evidence",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("observation_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("source_key", sa.String(length=100), nullable=False),
        sa.Column("target_url", sa.String(length=500), nullable=False),
        sa.Column("final_url", sa.String(length=500), nullable=False),
        sa.Column("domain", sa.String(length=255), nullable=False),
        sa.Column("http_status", sa.Integer(), nullable=False),
        sa.Column("content_type", sa.String(length=120), nullable=True),
        sa.Column("content_sha256", sa.String(length=64), nullable=False),
        sa.Column("robots_allowed", sa.Boolean(), nullable=False),
        sa.Column("raw_storage_uri", sa.String(length=500), nullable=True),
        sa.Column("extracted_text_preview", sa.Text(), nullable=False),
        sa.Column("extraction_version", sa.String(length=50), nullable=False),
        sa.Column("evidence_json", _JSONType, nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["observation_id"],
            [f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id"],
            name="fk_crawl_evidence_obs_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_crawl_evidence"),
        sa.UniqueConstraint(
            "observation_id",
            "content_sha256",
            "extraction_version",
            name="uq_crawl_evidence_obs_hash_ver",
        ),
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )
    op.create_index(
        "ix_crawl_evidence_domain",
        "crawl_evidence",
        ["domain"],
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )
    op.create_index(
        "ix_staging_extraction_crawl_evidence_observation_id",
        "crawl_evidence",
        ["observation_id"],
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )
    op.create_index(
        "ix_staging_extraction_crawl_evidence_source_key",
        "crawl_evidence",
        ["source_key"],
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )
    op.create_index(
        "ix_staging_extraction_crawl_evidence_content_sha256",
        "crawl_evidence",
        ["content_sha256"],
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )

    op.create_table(
        "enriched_company_observations",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("observation_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("crawl_evidence_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("source_key", sa.String(length=100), nullable=False),
        sa.Column("source_channel", sa.String(length=50), nullable=False),
        sa.Column("run_id", sa.String(length=100), nullable=False),
        sa.Column("extraction_version", sa.String(length=50), nullable=False),
        sa.Column("llm_model", sa.String(length=120), nullable=True),
        sa.Column("prompt_version", sa.String(length=80), nullable=True),
        sa.Column("canonical_domain", sa.String(length=255), nullable=True),
        sa.Column("website_url", sa.String(length=500), nullable=True),
        sa.Column("website_verified", sa.Boolean(), nullable=False),
        sa.Column("company_name", sa.String(length=300), nullable=True),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("primary_industry", sa.String(length=150), nullable=True),
        sa.Column("taxonomy_code", sa.String(length=32), nullable=True),
        sa.Column("taxonomy_system", sa.String(length=32), nullable=True),
        sa.Column("sub_industries_json", _JSONType, nullable=False),
        sa.Column("tech_stack_json", _JSONType, nullable=False),
        sa.Column("leadership_cues_json", _JSONType, nullable=False),
        sa.Column("business_contacts_json", _JSONType, nullable=False),
        sa.Column("overall_confidence", sa.Float(), nullable=False),
        sa.Column("field_confidences_json", _JSONType, nullable=False),
        sa.Column("enriched_payload_json", _JSONType, nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["crawl_evidence_id"],
            [f"{DatabaseDomain.STAGING_EXTRACTION.value}.crawl_evidence.id"],
            name="fk_enriched_obs_crawl_id",
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["observation_id"],
            [f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id"],
            name="fk_enriched_obs_raw_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_enriched_company_observations"),
        sa.UniqueConstraint(
            "observation_id",
            "extraction_version",
            name="uq_enriched_obs_version",
        ),
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )
    op.create_index(
        "ix_enriched_obs_channel_domain",
        "enriched_company_observations",
        ["source_channel", "canonical_domain"],
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )
    op.create_index(
        "ix_enriched_obs_observation_id",
        "enriched_company_observations",
        ["observation_id"],
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )
    op.create_index(
        "ix_enriched_obs_crawl_evidence_id",
        "enriched_company_observations",
        ["crawl_evidence_id"],
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )
    op.create_index(
        "ix_enriched_obs_source_key",
        "enriched_company_observations",
        ["source_key"],
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )
    op.create_index(
        "ix_enriched_obs_source_channel",
        "enriched_company_observations",
        ["source_channel"],
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )
    op.create_index(
        "ix_enriched_obs_run_id",
        "enriched_company_observations",
        ["run_id"],
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )
    op.create_index(
        "ix_enriched_obs_canonical_domain",
        "enriched_company_observations",
        ["canonical_domain"],
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )
    op.create_index(
        "ix_enriched_obs_taxonomy_code",
        "enriched_company_observations",
        ["taxonomy_code"],
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )


def downgrade() -> None:
    op.drop_table("enriched_company_observations", schema=DatabaseDomain.STAGING_EXTRACTION.value)
    op.drop_table("crawl_evidence", schema=DatabaseDomain.STAGING_EXTRACTION.value)
