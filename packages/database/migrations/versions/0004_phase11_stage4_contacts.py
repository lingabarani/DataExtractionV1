"""Phase 11 Stage 4 table: business_contacts in contact_intelligence schema.

Revision ID: 0004_phase11_contacts
Revises: 0003_phase10_identity
Create Date: 2026-12-09
"""

from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

from packages.database.domains import DatabaseDomain

revision: str = "0004_phase11_contacts"
down_revision: Union[str, Sequence[str], None] = "0003_phase10_identity"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_JSONType = sa.JSON().with_variant(postgresql.JSONB(astext_type=sa.Text()), "postgresql")


def upgrade() -> None:
    op.create_table(
        "business_contacts",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("canonical_org_uuid", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("source_observation_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("enriched_observation_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("contact_key", sa.String(length=64), nullable=False),
        sa.Column("contact_type", sa.String(length=32), nullable=False),
        sa.Column("full_name", sa.String(length=200), nullable=True),
        sa.Column("raw_role_title", sa.String(length=200), nullable=True),
        sa.Column("normalized_role", sa.String(length=120), nullable=True),
        sa.Column("department", sa.String(length=80), nullable=True),
        sa.Column("seniority_level", sa.String(length=40), nullable=True),
        sa.Column("is_role_based_contact", sa.Boolean(), nullable=False),
        sa.Column("raw_value", sa.String(length=320), nullable=True),
        sa.Column("normalized_value", sa.String(length=320), nullable=False),
        sa.Column("value_sha256", sa.String(length=64), nullable=False),
        sa.Column("email_domain", sa.String(length=255), nullable=True),
        sa.Column("domain_matches_org", sa.Boolean(), nullable=False),
        sa.Column("syntax_valid", sa.Boolean(), nullable=False),
        sa.Column("mx_valid", sa.Boolean(), nullable=True),
        sa.Column("validation_status", sa.String(length=32), nullable=False),
        sa.Column("validation_method", sa.String(length=64), nullable=False),
        sa.Column("phone_country_code", sa.String(length=8), nullable=True),
        sa.Column("confidence_score", sa.Float(), nullable=False),
        sa.Column("is_public_business_contact", sa.Boolean(), nullable=False),
        sa.Column("is_suppressed", sa.Boolean(), nullable=False),
        sa.Column("suppression_reason", sa.String(length=120), nullable=True),
        sa.Column("source_url", sa.String(length=500), nullable=True),
        sa.Column("source_key", sa.String(length=100), nullable=True),
        sa.Column("extraction_version", sa.String(length=50), nullable=False),
        sa.Column("run_id", sa.String(length=100), nullable=True),
        sa.Column("metadata_json", _JSONType, nullable=False),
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
            name="fk_bus_contact_canon_org_id",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["source_observation_id"],
            [f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id"],
            name="fk_bus_contact_raw_obs_id",
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["enriched_observation_id"],
            [f"{DatabaseDomain.STAGING_EXTRACTION.value}.enriched_company_observations.id"],
            name="fk_bus_contact_enr_obs_id",
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_business_contacts"),
        sa.UniqueConstraint("contact_key", name="uq_bus_contact_key"),
        sa.UniqueConstraint(
            "canonical_org_uuid",
            "contact_type",
            "normalized_value",
            name="uq_bus_contact_org_type_val",
        ),
        schema=DatabaseDomain.CONTACT_INTELLIGENCE.value,
    )
    op.create_index(
        "ix_bus_contact_org_uuid",
        "business_contacts",
        ["canonical_org_uuid"],
        schema=DatabaseDomain.CONTACT_INTELLIGENCE.value,
    )
    op.create_index(
        "ix_bus_contact_val_hash",
        "business_contacts",
        ["value_sha256"],
        schema=DatabaseDomain.CONTACT_INTELLIGENCE.value,
    )
    op.create_index(
        "ix_bus_contact_type_status",
        "business_contacts",
        ["contact_type", "validation_status"],
        schema=DatabaseDomain.CONTACT_INTELLIGENCE.value,
    )
    op.create_index(
        "ix_bus_contact_suppressed",
        "business_contacts",
        ["is_suppressed"],
        schema=DatabaseDomain.CONTACT_INTELLIGENCE.value,
    )
    op.create_index(
        "ix_bus_contact_email_domain",
        "business_contacts",
        ["email_domain"],
        schema=DatabaseDomain.CONTACT_INTELLIGENCE.value,
    )
    op.create_index(
        "ix_bus_contact_run_id",
        "business_contacts",
        ["run_id"],
        schema=DatabaseDomain.CONTACT_INTELLIGENCE.value,
    )


def downgrade() -> None:
    op.drop_index(
        "ix_bus_contact_run_id",
        table_name="business_contacts",
        schema=DatabaseDomain.CONTACT_INTELLIGENCE.value,
    )
    op.drop_index(
        "ix_bus_contact_email_domain",
        table_name="business_contacts",
        schema=DatabaseDomain.CONTACT_INTELLIGENCE.value,
    )
    op.drop_index(
        "ix_bus_contact_suppressed",
        table_name="business_contacts",
        schema=DatabaseDomain.CONTACT_INTELLIGENCE.value,
    )
    op.drop_index(
        "ix_bus_contact_type_status",
        table_name="business_contacts",
        schema=DatabaseDomain.CONTACT_INTELLIGENCE.value,
    )
    op.drop_index(
        "ix_bus_contact_val_hash",
        table_name="business_contacts",
        schema=DatabaseDomain.CONTACT_INTELLIGENCE.value,
    )
    op.drop_index(
        "ix_bus_contact_org_uuid",
        table_name="business_contacts",
        schema=DatabaseDomain.CONTACT_INTELLIGENCE.value,
    )
    op.drop_table(
        "business_contacts",
        schema=DatabaseDomain.CONTACT_INTELLIGENCE.value,
    )
