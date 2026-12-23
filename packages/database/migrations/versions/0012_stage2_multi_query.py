"""Stage 2 multi-query search ledger, result links, and organization checkpoints.

Revision ID: 0012_stage2_multi_query
Revises: 0011_gmaps_p0_reliability
Create Date: 2026-12-17
"""

from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

from packages.database.domains import DatabaseDomain

revision: str = "0012_stage2_multi_query"
down_revision: Union[str, Sequence[str], None] = "0011_gmaps_p0_reliability"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_STAGING = DatabaseDomain.STAGING_EXTRACTION.value
_RAW = DatabaseDomain.RAW_EXTRACTION.value


def upgrade() -> None:
    op.add_column(
        "enriched_company_observations",
        sa.Column(
            "organization_id",
            sa.Uuid(as_uuid=True),
            sa.ForeignKey(
                f"{_RAW}.gmaps_discovered_businesses.id",
                name="fk_enriched_obs_org_id",
                ondelete="SET NULL",
            ),
            nullable=True,
        ),
        schema=_STAGING,
    )
    op.create_index(
        "ix_enriched_obs_organization_id",
        "enriched_company_observations",
        ["organization_id"],
        schema=_STAGING,
    )
    op.drop_constraint(
        "uq_enriched_obs_version",
        "enriched_company_observations",
        schema=_STAGING,
        type_="unique",
    )
    op.create_index(
        "uq_enriched_obs_legacy_version",
        "enriched_company_observations",
        ["observation_id", "extraction_version"],
        unique=True,
        schema=_STAGING,
        postgresql_where=sa.text("organization_id IS NULL"),
    )
    op.create_index(
        "uq_enriched_org_version",
        "enriched_company_observations",
        ["organization_id", "extraction_version"],
        unique=True,
        schema=_STAGING,
        postgresql_where=sa.text("organization_id IS NOT NULL"),
    )

    op.create_table(
        "stage2_search_queries",
        sa.Column("id", sa.Uuid(as_uuid=True), primary_key=True),
        sa.Column(
            "organization_id",
            sa.Uuid(as_uuid=True),
            sa.ForeignKey(
                f"{_RAW}.gmaps_discovered_businesses.id",
                name="fk_s2_sq_org_id",
                ondelete="CASCADE",
            ),
            nullable=False,
        ),
        sa.Column(
            "raw_observation_id",
            sa.Uuid(as_uuid=True),
            sa.ForeignKey(
                f"{_RAW}.raw_observations.id",
                name="fk_s2_sq_raw_obs_id",
                ondelete="SET NULL",
            ),
            nullable=True,
        ),
        sa.Column("run_id", sa.String(100), nullable=False),
        sa.Column("query_id", sa.String(64), nullable=False),
        sa.Column("query_category", sa.String(64), nullable=False),
        sa.Column("query_text", sa.Text(), nullable=False),
        sa.Column("priority", sa.Integer(), nullable=False, server_default="5"),
        sa.Column("country", sa.String(8), nullable=False),
        sa.Column("language", sa.String(8), nullable=False, server_default="en"),
        sa.Column("execution_status", sa.String(32), nullable=False, server_default="pending"),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("result_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("executed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("organization_id", "query_id", name="uq_s2_sq_org_qid"),
        schema=_STAGING,
    )
    op.create_index(
        "ix_s2_sq_org_status",
        "stage2_search_queries",
        ["organization_id", "execution_status"],
        schema=_STAGING,
    )
    op.create_index("ix_s2_sq_run_id", "stage2_search_queries", ["run_id"], schema=_STAGING)

    op.create_table(
        "stage2_search_results",
        sa.Column("id", sa.Uuid(as_uuid=True), primary_key=True),
        sa.Column(
            "organization_id",
            sa.Uuid(as_uuid=True),
            sa.ForeignKey(
                f"{_RAW}.gmaps_discovered_businesses.id",
                name="fk_s2_sr_org_id",
                ondelete="CASCADE",
            ),
            nullable=False,
        ),
        sa.Column("normalized_url", sa.String(1000), nullable=False),
        sa.Column("url_sha256", sa.String(64), nullable=False),
        sa.Column("domain", sa.String(255), nullable=False),
        sa.Column("result_class", sa.String(48), nullable=False, server_default="third_party_mention"),
        sa.Column("title", sa.String(500), nullable=False, server_default=""),
        sa.Column("snippet", sa.Text(), nullable=False, server_default=""),
        sa.Column("engine", sa.String(80), nullable=True),
        sa.Column("http_verified", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("metadata_json", sa.JSON(), nullable=False, server_default="{}"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("organization_id", "url_sha256", name="uq_s2_sr_org_urlhash"),
        schema=_STAGING,
    )
    op.create_index(
        "ix_s2_sr_org_class",
        "stage2_search_results",
        ["organization_id", "result_class"],
        schema=_STAGING,
    )
    op.create_index("ix_s2_sr_domain", "stage2_search_results", ["domain"], schema=_STAGING)

    op.create_table(
        "stage2_query_result_links",
        sa.Column("id", sa.Uuid(as_uuid=True), primary_key=True),
        sa.Column(
            "query_record_id",
            sa.Uuid(as_uuid=True),
            sa.ForeignKey(
                f"{_STAGING}.stage2_search_queries.id",
                name="fk_s2_qrl_query_id",
                ondelete="CASCADE",
            ),
            nullable=False,
        ),
        sa.Column(
            "result_record_id",
            sa.Uuid(as_uuid=True),
            sa.ForeignKey(
                f"{_STAGING}.stage2_search_results.id",
                name="fk_s2_qrl_result_id",
                ondelete="CASCADE",
            ),
            nullable=False,
        ),
        sa.Column("query_category", sa.String(64), nullable=False),
        sa.Column("rank", sa.Integer(), nullable=False, server_default="1"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("query_record_id", "result_record_id", name="uq_s2_qrl_q_r"),
        schema=_STAGING,
    )
    op.create_index(
        "ix_s2_qrl_result_id",
        "stage2_query_result_links",
        ["result_record_id"],
        schema=_STAGING,
    )

    op.create_table(
        "stage2_organization_checkpoints",
        sa.Column("id", sa.Uuid(as_uuid=True), primary_key=True),
        sa.Column(
            "organization_id",
            sa.Uuid(as_uuid=True),
            sa.ForeignKey(
                f"{_RAW}.gmaps_discovered_businesses.id",
                name="fk_s2_org_chk_org_id",
                ondelete="CASCADE",
            ),
            nullable=False,
        ),
        sa.Column(
            "raw_observation_id",
            sa.Uuid(as_uuid=True),
            sa.ForeignKey(
                f"{_RAW}.raw_observations.id",
                name="fk_s2_org_chk_raw_obs_id",
                ondelete="SET NULL",
            ),
            nullable=True,
        ),
        sa.Column("extraction_version", sa.String(50), nullable=False, server_default="2.0.0"),
        sa.Column("run_id", sa.String(100), nullable=False),
        sa.Column("status", sa.String(32), nullable=False, server_default="pending"),
        sa.Column("queries_total", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("queries_completed", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("queries_failed", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("results_discovered", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("website_verified", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("crawl_status", sa.String(32), nullable=False, server_default="pending"),
        sa.Column("extraction_status", sa.String(32), nullable=False, server_default="pending"),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("organization_id", "extraction_version", name="uq_s2_org_chk_ver"),
        schema=_STAGING,
    )
    op.create_index(
        "ix_s2_org_chk_status",
        "stage2_organization_checkpoints",
        ["status"],
        schema=_STAGING,
    )
    op.create_index(
        "ix_s2_org_chk_run_id",
        "stage2_organization_checkpoints",
        ["run_id"],
        schema=_STAGING,
    )


def downgrade() -> None:
    op.drop_table("stage2_organization_checkpoints", schema=_STAGING)
    op.drop_table("stage2_query_result_links", schema=_STAGING)
    op.drop_table("stage2_search_results", schema=_STAGING)
    op.drop_table("stage2_search_queries", schema=_STAGING)
    op.drop_index("uq_enriched_org_version", table_name="enriched_company_observations", schema=_STAGING)
    op.drop_index(
        "uq_enriched_obs_legacy_version",
        table_name="enriched_company_observations",
        schema=_STAGING,
    )
    op.create_unique_constraint(
        "uq_enriched_obs_version",
        "enriched_company_observations",
        ["observation_id", "extraction_version"],
        schema=_STAGING,
    )
    op.drop_index(
        "ix_enriched_obs_organization_id",
        table_name="enriched_company_observations",
        schema=_STAGING,
    )
    op.drop_column("enriched_company_observations", "organization_id", schema=_STAGING)
