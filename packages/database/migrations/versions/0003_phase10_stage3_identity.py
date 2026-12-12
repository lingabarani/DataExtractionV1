"""Phase 10 Stage 3 tables: canonical_organizations, organization_source_links, entity_merge_history.

Revision ID: 0003_phase10_identity
Revises: 0002_phase9_enrichment
Create Date: 2026-12-09
"""

from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

from packages.database.domains import DatabaseDomain

revision: str = "0003_phase10_identity"
down_revision: Union[str, Sequence[str], None] = "0002_phase9_enrichment"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_JSONType = sa.JSON().with_variant(postgresql.JSONB(astext_type=sa.Text()), "postgresql")


def upgrade() -> None:
    op.create_table(
        "canonical_organizations",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("canonical_org_id", sa.String(length=64), nullable=False),
        sa.Column("canonical_name", sa.String(length=300), nullable=False),
        sa.Column("normalized_name", sa.String(length=300), nullable=False),
        sa.Column("primary_domain", sa.String(length=255), nullable=True),
        sa.Column("normalized_phone", sa.String(length=64), nullable=True),
        sa.Column("country_code", sa.String(length=8), nullable=True),
        sa.Column("state_code", sa.String(length=32), nullable=True),
        sa.Column("city", sa.String(length=150), nullable=True),
        sa.Column("postal_code", sa.String(length=32), nullable=True),
        sa.Column("normalized_address", sa.String(length=400), nullable=True),
        sa.Column("primary_industry", sa.String(length=150), nullable=True),
        sa.Column("taxonomy_code", sa.String(length=32), nullable=True),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("merged_into_org_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("source_count", sa.Integer(), nullable=False),
        sa.Column("confidence_score", sa.Float(), nullable=False),
        sa.Column("resolution_version", sa.String(length=50), nullable=False),
        sa.Column("attributes_json", _JSONType, nullable=False),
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
            ["merged_into_org_id"],
            [f"{DatabaseDomain.IDENTITY_RESOLUTION.value}.canonical_organizations.id"],
            name="fk_canon_org_merged_into_id",
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_canonical_organizations"),
        sa.UniqueConstraint("canonical_org_id", name="uq_canon_org_external_id"),
        schema=DatabaseDomain.IDENTITY_RESOLUTION.value,
    )
    op.create_index(
        "ix_canon_org_norm_name",
        "canonical_organizations",
        ["normalized_name"],
        schema=DatabaseDomain.IDENTITY_RESOLUTION.value,
    )
    op.create_index(
        "ix_canon_org_domain",
        "canonical_organizations",
        ["primary_domain"],
        schema=DatabaseDomain.IDENTITY_RESOLUTION.value,
    )
    op.create_index(
        "ix_canon_org_phone",
        "canonical_organizations",
        ["normalized_phone"],
        schema=DatabaseDomain.IDENTITY_RESOLUTION.value,
    )
    op.create_index(
        "ix_canon_org_country_state",
        "canonical_organizations",
        ["country_code", "state_code"],
        schema=DatabaseDomain.IDENTITY_RESOLUTION.value,
    )
    op.create_index(
        "ix_canon_org_status",
        "canonical_organizations",
        ["status"],
        schema=DatabaseDomain.IDENTITY_RESOLUTION.value,
    )

    op.create_table(
        "organization_source_links",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("canonical_org_uuid", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("observation_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("enriched_observation_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("source_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("source_key", sa.String(length=100), nullable=False),
        sa.Column("source_channel", sa.String(length=50), nullable=False),
        sa.Column("external_record_id", sa.String(length=255), nullable=False),
        sa.Column("match_score", sa.Float(), nullable=False),
        sa.Column("match_method", sa.String(length=80), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False),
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
            ["canonical_org_uuid"],
            [f"{DatabaseDomain.IDENTITY_RESOLUTION.value}.canonical_organizations.id"],
            name="fk_org_src_link_canon_id",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["enriched_observation_id"],
            [f"{DatabaseDomain.STAGING_EXTRACTION.value}.enriched_company_observations.id"],
            name="fk_org_src_link_enr_id",
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["observation_id"],
            [f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id"],
            name="fk_org_src_link_obs_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_organization_source_links"),
        sa.UniqueConstraint("observation_id", name="uq_org_src_link_obs_id"),
        schema=DatabaseDomain.IDENTITY_RESOLUTION.value,
    )
    op.create_index(
        "ix_org_src_link_org_uuid",
        "organization_source_links",
        ["canonical_org_uuid"],
        schema=DatabaseDomain.IDENTITY_RESOLUTION.value,
    )
    op.create_index(
        "ix_org_src_link_source_ext",
        "organization_source_links",
        ["source_key", "external_record_id"],
        schema=DatabaseDomain.IDENTITY_RESOLUTION.value,
    )
    op.create_index(
        "ix_org_src_link_channel",
        "organization_source_links",
        ["source_channel"],
        schema=DatabaseDomain.IDENTITY_RESOLUTION.value,
    )

    op.create_table(
        "entity_merge_history",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("operation", sa.String(length=32), nullable=False),
        sa.Column("target_org_uuid", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("source_org_uuid", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("observation_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("source_key", sa.String(length=100), nullable=True),
        sa.Column("external_record_id", sa.String(length=255), nullable=True),
        sa.Column("match_score", sa.Float(), nullable=True),
        sa.Column("reason", sa.String(length=300), nullable=False),
        sa.Column("actor", sa.String(length=120), nullable=False),
        sa.Column("evidence_json", _JSONType, nullable=False),
        sa.Column(
            "occurred_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["target_org_uuid"],
            [f"{DatabaseDomain.IDENTITY_RESOLUTION.value}.canonical_organizations.id"],
            name="fk_merge_hist_target_org_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_entity_merge_history"),
        schema=DatabaseDomain.IDENTITY_RESOLUTION.value,
    )
    op.create_index(
        "ix_merge_hist_target_org",
        "entity_merge_history",
        ["target_org_uuid"],
        schema=DatabaseDomain.IDENTITY_RESOLUTION.value,
    )
    op.create_index(
        "ix_merge_hist_obs_id",
        "entity_merge_history",
        ["observation_id"],
        schema=DatabaseDomain.IDENTITY_RESOLUTION.value,
    )
    op.create_index(
        "ix_merge_hist_operation",
        "entity_merge_history",
        ["operation"],
        schema=DatabaseDomain.IDENTITY_RESOLUTION.value,
    )


def downgrade() -> None:
    op.drop_table("entity_merge_history", schema=DatabaseDomain.IDENTITY_RESOLUTION.value)
    op.drop_table("organization_source_links", schema=DatabaseDomain.IDENTITY_RESOLUTION.value)
    op.drop_table("canonical_organizations", schema=DatabaseDomain.IDENTITY_RESOLUTION.value)
