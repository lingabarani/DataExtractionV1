"""Phase 14 Stage 7 & Freshness tables: search projections (GIN FTS/trgm), leads, exports, freshness.

Revision ID: 0007_phase14_serving
Revises: 0006_phase13_publication
Create Date: 2026-12-09
"""

from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

from packages.database.domains import DatabaseDomain

revision: str = "0007_phase14_serving"
down_revision: Union[str, Sequence[str], None] = "0006_phase13_publication"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_JSONType = sa.JSON().with_variant(postgresql.JSONB(astext_type=sa.Text()), "postgresql")
_TSVectorType = sa.Text().with_variant(postgresql.TSVECTOR(), "postgresql")


def upgrade() -> None:
    op.create_table(
        "company_search_projections",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("canonical_org_uuid", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("canonical_org_id", sa.String(length=64), nullable=False),
        sa.Column("tenant_id", sa.String(length=100), nullable=True),
        sa.Column("canonical_name", sa.String(length=300), nullable=False),
        sa.Column("normalized_name", sa.String(length=300), nullable=False),
        sa.Column("primary_domain", sa.String(length=255), nullable=True),
        sa.Column("normalized_phone", sa.String(length=64), nullable=True),
        sa.Column("country_code", sa.String(length=8), nullable=True),
        sa.Column("state_code", sa.String(length=32), nullable=True),
        sa.Column("city", sa.String(length=150), nullable=True),
        sa.Column("postal_code", sa.String(length=32), nullable=True),
        sa.Column("primary_industry", sa.String(length=150), nullable=True),
        sa.Column("taxonomy_code", sa.String(length=32), nullable=True),
        sa.Column("quality_score", sa.Float(), nullable=False),
        sa.Column("approved_contacts_count", sa.Integer(), nullable=False),
        sa.Column("publication_version", sa.String(length=64), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False),
        sa.Column("search_document", sa.Text(), nullable=False),
        sa.Column("search_tsv", _TSVectorType, nullable=True),
        sa.Column("profile_json", _JSONType, nullable=False),
        sa.Column(
            "projected_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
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
            name="fk_srch_co_canon_org_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_company_search_projections"),
        sa.UniqueConstraint("canonical_org_uuid", name="uq_srch_co_canon_org_uuid"),
        sa.UniqueConstraint("canonical_org_id", name="uq_srch_co_canon_org_id"),
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
    )
    op.create_index(
        "ix_srch_co_tenant",
        "company_search_projections",
        ["tenant_id"],
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
    )
    op.create_index(
        "ix_srch_co_geo",
        "company_search_projections",
        ["country_code", "state_code", "city"],
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
    )
    op.create_index(
        "ix_srch_co_industry_qual",
        "company_search_projections",
        ["taxonomy_code", "quality_score"],
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
    )
    op.create_index(
        "ix_srch_co_tsv_gin",
        "company_search_projections",
        ["search_tsv"],
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
        postgresql_using="gin",
    )
    op.create_index(
        "ix_srch_co_name_trgm_gin",
        "company_search_projections",
        ["canonical_name"],
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
        postgresql_using="gin",
        postgresql_ops={"canonical_name": "gin_trgm_ops"},
    )
    op.create_index(
        "ix_srch_co_doc_trgm_gin",
        "company_search_projections",
        ["search_document"],
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
        postgresql_using="gin",
        postgresql_ops={"search_document": "gin_trgm_ops"},
    )

    op.create_table(
        "contact_search_projections",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("business_contact_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("canonical_org_uuid", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("canonical_org_id", sa.String(length=64), nullable=False),
        sa.Column("tenant_id", sa.String(length=100), nullable=True),
        sa.Column("company_name", sa.String(length=300), nullable=False),
        sa.Column("contact_type", sa.String(length=32), nullable=False),
        sa.Column("full_name", sa.String(length=200), nullable=True),
        sa.Column("normalized_role", sa.String(length=120), nullable=True),
        sa.Column("department", sa.String(length=80), nullable=True),
        sa.Column("seniority_level", sa.String(length=40), nullable=True),
        sa.Column("is_role_based", sa.Boolean(), nullable=False),
        sa.Column("contact_value", sa.String(length=320), nullable=False),
        sa.Column("country_code", sa.String(length=8), nullable=True),
        sa.Column("validation_status", sa.String(length=32), nullable=False),
        sa.Column("confidence_score", sa.Float(), nullable=False),
        sa.Column("is_suppressed", sa.Boolean(), nullable=False),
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
            ["business_contact_id"],
            [f"{DatabaseDomain.CONTACT_INTELLIGENCE.value}.business_contacts.id"],
            name="fk_srch_ct_bus_contact_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_contact_search_projections"),
        sa.UniqueConstraint("business_contact_id", name="uq_srch_ct_bus_contact_id"),
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
    )
    op.create_index(
        "ix_srch_ct_org_uuid",
        "contact_search_projections",
        ["canonical_org_uuid"],
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
    )
    op.create_index(
        "ix_srch_ct_tenant",
        "contact_search_projections",
        ["tenant_id"],
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
    )
    op.create_index(
        "ix_srch_ct_dept_type",
        "contact_search_projections",
        ["department", "contact_type"],
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
    )
    op.create_index(
        "ix_srch_ct_suppressed",
        "contact_search_projections",
        ["is_suppressed"],
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
    )
    op.create_index(
        "ix_srch_ct_role_trgm_gin",
        "contact_search_projections",
        ["normalized_role"],
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
        postgresql_using="gin",
        postgresql_ops={"normalized_role": "gin_trgm_ops"},
    )
    op.create_index(
        "ix_srch_ct_co_trgm_gin",
        "contact_search_projections",
        ["company_name"],
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
        postgresql_using="gin",
        postgresql_ops={"company_name": "gin_trgm_ops"},
    )

    op.create_table(
        "lead_lists",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("tenant_id", sa.String(length=100), nullable=False),
        sa.Column("name", sa.String(length=160), nullable=False),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("created_by", sa.String(length=120), nullable=False),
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
        sa.PrimaryKeyConstraint("id", name="pk_lead_lists"),
        sa.UniqueConstraint("tenant_id", "name", name="uq_lead_lists_tenant_name"),
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
    )
    op.create_index(
        "ix_lead_lists_tenant_id",
        "lead_lists",
        ["tenant_id"],
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
    )

    op.create_table(
        "lead_items",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("lead_list_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("tenant_id", sa.String(length=100), nullable=False),
        sa.Column("canonical_org_id", sa.String(length=64), nullable=False),
        sa.Column("company_name", sa.String(length=300), nullable=False),
        sa.Column("lead_status", sa.String(length=32), nullable=False),
        sa.Column("notes", sa.Text(), nullable=True),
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
            ["lead_list_id"],
            [f"{DatabaseDomain.SEARCH_PROJECTIONS.value}.lead_lists.id"],
            name="fk_lead_item_list_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_lead_items"),
        sa.UniqueConstraint("lead_list_id", "canonical_org_id", name="uq_lead_item_list_org"),
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
    )
    op.create_index(
        "ix_lead_item_tenant_id",
        "lead_items",
        ["tenant_id"],
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
    )
    op.create_index(
        "ix_lead_item_status",
        "lead_items",
        ["lead_status"],
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
    )

    op.create_table(
        "data_exports",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("tenant_id", sa.String(length=100), nullable=False),
        sa.Column("export_format", sa.String(length=24), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("row_count", sa.Integer(), nullable=False),
        sa.Column("file_path", sa.String(length=500), nullable=False),
        sa.Column("sha256", sa.String(length=64), nullable=False),
        sa.Column("filter_json", _JSONType, nullable=False),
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
        sa.PrimaryKeyConstraint("id", name="pk_data_exports"),
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
    )
    op.create_index(
        "ix_data_exports_tenant_id",
        "data_exports",
        ["tenant_id"],
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
    )
    op.create_index(
        "ix_data_exports_status",
        "data_exports",
        ["status"],
        schema=DatabaseDomain.SEARCH_PROJECTIONS.value,
    )

    op.create_table(
        "freshness_monitors",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("canonical_org_uuid", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("canonical_org_id", sa.String(length=64), nullable=False),
        sa.Column("refresh_interval_days", sa.Integer(), nullable=False),
        sa.Column("staleness_status", sa.String(length=32), nullable=False),
        sa.Column("last_snapshot_sha256", sa.String(length=64), nullable=False),
        sa.Column(
            "last_checked_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "next_recheck_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("recheck_count", sa.Integer(), nullable=False),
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
            name="fk_fresh_mon_canon_org_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_freshness_monitors"),
        sa.UniqueConstraint("canonical_org_uuid", name="uq_fresh_mon_canon_org_uuid"),
        schema=DatabaseDomain.FRESHNESS_OPS.value,
    )
    op.create_index(
        "ix_fresh_mon_status",
        "freshness_monitors",
        ["staleness_status"],
        schema=DatabaseDomain.FRESHNESS_OPS.value,
    )
    op.create_index(
        "ix_fresh_mon_next_recheck",
        "freshness_monitors",
        ["next_recheck_at"],
        schema=DatabaseDomain.FRESHNESS_OPS.value,
    )

    op.create_table(
        "change_events",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("canonical_org_uuid", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("canonical_org_id", sa.String(length=64), nullable=False),
        sa.Column("change_type", sa.String(length=64), nullable=False),
        sa.Column("severity", sa.String(length=24), nullable=False),
        sa.Column("changed_fields_json", _JSONType, nullable=False),
        sa.Column("revalidation_triggered", sa.Boolean(), nullable=False),
        sa.Column("republished_version", sa.String(length=64), nullable=True),
        sa.Column(
            "detected_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["canonical_org_uuid"],
            [f"{DatabaseDomain.IDENTITY_RESOLUTION.value}.canonical_organizations.id"],
            name="fk_chg_evt_canon_org_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_change_events"),
        schema=DatabaseDomain.FRESHNESS_OPS.value,
    )
    op.create_index(
        "ix_chg_evt_org_uuid",
        "change_events",
        ["canonical_org_uuid"],
        schema=DatabaseDomain.FRESHNESS_OPS.value,
    )
    op.create_index(
        "ix_chg_evt_detected",
        "change_events",
        ["detected_at"],
        schema=DatabaseDomain.FRESHNESS_OPS.value,
    )
    op.create_index(
        "ix_chg_evt_revalidated",
        "change_events",
        ["revalidation_triggered"],
        schema=DatabaseDomain.FRESHNESS_OPS.value,
    )


def downgrade() -> None:
    op.drop_index("ix_chg_evt_revalidated", table_name="change_events", schema=DatabaseDomain.FRESHNESS_OPS.value)
    op.drop_index("ix_chg_evt_detected", table_name="change_events", schema=DatabaseDomain.FRESHNESS_OPS.value)
    op.drop_index("ix_chg_evt_org_uuid", table_name="change_events", schema=DatabaseDomain.FRESHNESS_OPS.value)
    op.drop_table("change_events", schema=DatabaseDomain.FRESHNESS_OPS.value)

    op.drop_index("ix_fresh_mon_next_recheck", table_name="freshness_monitors", schema=DatabaseDomain.FRESHNESS_OPS.value)
    op.drop_index("ix_fresh_mon_status", table_name="freshness_monitors", schema=DatabaseDomain.FRESHNESS_OPS.value)
    op.drop_table("freshness_monitors", schema=DatabaseDomain.FRESHNESS_OPS.value)

    op.drop_index("ix_data_exports_status", table_name="data_exports", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)
    op.drop_index("ix_data_exports_tenant_id", table_name="data_exports", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)
    op.drop_table("data_exports", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)

    op.drop_index("ix_lead_item_status", table_name="lead_items", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)
    op.drop_index("ix_lead_item_tenant_id", table_name="lead_items", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)
    op.drop_table("lead_items", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)

    op.drop_index("ix_lead_lists_tenant_id", table_name="lead_lists", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)
    op.drop_table("lead_lists", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)

    op.drop_index("ix_srch_ct_co_trgm_gin", table_name="contact_search_projections", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)
    op.drop_index("ix_srch_ct_role_trgm_gin", table_name="contact_search_projections", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)
    op.drop_index("ix_srch_ct_suppressed", table_name="contact_search_projections", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)
    op.drop_index("ix_srch_ct_dept_type", table_name="contact_search_projections", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)
    op.drop_index("ix_srch_ct_tenant", table_name="contact_search_projections", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)
    op.drop_index("ix_srch_ct_org_uuid", table_name="contact_search_projections", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)
    op.drop_table("contact_search_projections", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)

    op.drop_index("ix_srch_co_doc_trgm_gin", table_name="company_search_projections", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)
    op.drop_index("ix_srch_co_name_trgm_gin", table_name="company_search_projections", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)
    op.drop_index("ix_srch_co_tsv_gin", table_name="company_search_projections", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)
    op.drop_index("ix_srch_co_industry_qual", table_name="company_search_projections", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)
    op.drop_index("ix_srch_co_geo", table_name="company_search_projections", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)
    op.drop_index("ix_srch_co_tenant", table_name="company_search_projections", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)
    op.drop_table("company_search_projections", schema=DatabaseDomain.SEARCH_PROJECTIONS.value)
