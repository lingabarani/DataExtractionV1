"""Add search pagination ledger, atomic business reservations, CSV export ledger, and PostGIS tile geometry.

Revision ID: 0011_gmaps_p0_reliability
Revises: 0010_gmaps_csv_and_resume
Create Date: 2026-12-14
"""

from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

from packages.database.domains import DatabaseDomain

revision: str = "0011_gmaps_p0_reliability"
down_revision: Union[str, Sequence[str], None] = "0010_gmaps_csv_and_resume"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_RAW = DatabaseDomain.RAW_EXTRACTION.value


def upgrade() -> None:
    op.add_column(
        "gmaps_geo_tiles",
        sa.Column("clipped_area_ratio", sa.Float(), nullable=False, server_default="1.0"),
        schema=_RAW,
    )
    op.add_column(
        "gmaps_geo_tiles",
        sa.Column("polygon_wkt", sa.Text(), nullable=True),
        schema=_RAW,
    )

    op.add_column(
        "gmaps_scrape_tasks",
        sa.Column("parent_task_id", sa.Uuid(as_uuid=True), nullable=True),
        schema=_RAW,
    )
    op.add_column(
        "gmaps_scrape_tasks",
        sa.Column("pagination_status", sa.String(32), nullable=False, server_default="pending"),
        schema=_RAW,
    )
    op.add_column(
        "gmaps_scrape_tasks",
        sa.Column("coverage_status", sa.String(32), nullable=False, server_default="pending"),
        schema=_RAW,
    )
    op.add_column(
        "gmaps_scrape_tasks",
        sa.Column("subdivision_reason", sa.String(80), nullable=True),
        schema=_RAW,
    )

    op.add_column(
        "gmaps_extraction_section_checkpoints",
        sa.Column("partial_reason", sa.String(64), nullable=True),
        schema=_RAW,
    )

    op.create_table(
        "gmaps_search_pages",
        sa.Column("id", sa.Uuid(as_uuid=True), primary_key=True),
        sa.Column(
            "search_task_id",
            sa.Uuid(as_uuid=True),
            sa.ForeignKey(
                f"{_RAW}.gmaps_scrape_tasks.id",
                name="fk_gm_search_page_task_id",
                ondelete="CASCADE",
            ),
            nullable=False,
        ),
        sa.Column(
            "raw_observation_id",
            sa.Uuid(as_uuid=True),
            sa.ForeignKey(
                f"{_RAW}.raw_observations.id",
                name="fk_gm_search_page_raw_obs_id",
                ondelete="SET NULL",
            ),
            nullable=True,
        ),
        sa.Column("run_id", sa.String(100), nullable=False),
        sa.Column("tile_id", sa.String(80), nullable=False),
        sa.Column("category_id", sa.String(40), nullable=False),
        sa.Column("page_number", sa.Integer(), nullable=False),
        sa.Column("offset_or_cursor", sa.String(255), nullable=True),
        sa.Column("requested_count", sa.Integer(), nullable=False, server_default="20"),
        sa.Column("returned_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("http_status", sa.Integer(), nullable=False, server_default="200"),
        sa.Column("response_sha256", sa.String(64), nullable=False),
        sa.Column("pagination_status", sa.String(32), nullable=False, server_default="confirmed_end"),
        sa.Column("has_more", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("collected_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("search_task_id", "page_number", name="uq_gm_search_page_task_num"),
        schema=_RAW,
    )
    op.create_index(
        "ix_gm_search_page_run_tile_cat",
        "gmaps_search_pages",
        ["run_id", "tile_id", "category_id"],
        schema=_RAW,
    )

    op.create_table(
        "gmaps_run_budgets",
        sa.Column("id", sa.Uuid(as_uuid=True), primary_key=True),
        sa.Column("run_id", sa.String(100), nullable=False),
        sa.Column("scope_key", sa.String(120), nullable=False, server_default="global"),
        sa.Column("max_businesses", sa.Integer(), nullable=True),
        sa.Column("reserved_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("run_id", "scope_key", name="uq_gm_budget_run_scope"),
        schema=_RAW,
    )

    op.create_table(
        "gmaps_business_reservations",
        sa.Column("id", sa.Uuid(as_uuid=True), primary_key=True),
        sa.Column("run_id", sa.String(100), nullable=False),
        sa.Column("country_code", sa.String(8), nullable=False),
        sa.Column("state_code", sa.String(32), nullable=False),
        sa.Column("category_id", sa.String(40), nullable=False),
        sa.Column("place_id", sa.String(255), nullable=False),
        sa.Column("cid", sa.String(80), nullable=True),
        sa.Column(
            "task_id",
            sa.Uuid(as_uuid=True),
            sa.ForeignKey(
                f"{_RAW}.gmaps_scrape_tasks.id",
                name="fk_gm_res_task_id",
                ondelete="CASCADE",
            ),
            nullable=False,
        ),
        sa.Column("discovered_business_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("worker_id", sa.String(120), nullable=True),
        sa.Column("status", sa.String(32), nullable=False, server_default="reserved"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("run_id", "category_id", "place_id", name="uq_gm_res_run_cat_place"),
        schema=_RAW,
    )
    op.create_index(
        "ix_gm_res_run_status",
        "gmaps_business_reservations",
        ["run_id", "status"],
        schema=_RAW,
    )

    op.create_table(
        "gmaps_csv_export_ledger",
        sa.Column("id", sa.Uuid(as_uuid=True), primary_key=True),
        sa.Column("run_id", sa.String(100), nullable=False),
        sa.Column(
            "discovered_business_id",
            sa.Uuid(as_uuid=True),
            sa.ForeignKey(
                f"{_RAW}.gmaps_discovered_businesses.id",
                name="fk_gm_csv_ledger_biz_id",
                ondelete="CASCADE",
            ),
            nullable=False,
        ),
        sa.Column("country_code", sa.String(8), nullable=False),
        sa.Column("state_code", sa.String(32), nullable=False),
        sa.Column("category_id", sa.String(40), nullable=False),
        sa.Column("csv_filename", sa.String(64), nullable=False),
        sa.Column("status", sa.String(32), nullable=False, server_default="pending"),
        sa.Column("row_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("file_path", sa.String(500), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("exported_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("discovered_business_id", "csv_filename", name="uq_gm_csv_ledger_biz_file"),
        schema=_RAW,
    )
    op.create_index(
        "ix_gm_csv_ledger_run_cat",
        "gmaps_csv_export_ledger",
        ["run_id", "country_code", "state_code", "category_id"],
        schema=_RAW,
    )

    if op.get_bind().dialect.name == "postgresql":
        op.execute("CREATE EXTENSION IF NOT EXISTS postgis")
        op.execute(f"ALTER TABLE {_RAW}.gmaps_geo_tiles ADD COLUMN IF NOT EXISTS geom geometry(Polygon, 4326)")
        op.execute(
            f"CREATE INDEX IF NOT EXISTS ix_gm_geo_tiles_geom ON {_RAW}.gmaps_geo_tiles USING GIST (geom)"
        )


def downgrade() -> None:
    if op.get_bind().dialect.name == "postgresql":
        op.execute(f"DROP INDEX IF EXISTS {_RAW}.ix_gm_geo_tiles_geom")
        op.execute(f"ALTER TABLE {_RAW}.gmaps_geo_tiles DROP COLUMN IF EXISTS geom")

    op.drop_index("ix_gm_csv_ledger_run_cat", table_name="gmaps_csv_export_ledger", schema=_RAW)
    op.drop_table("gmaps_csv_export_ledger", schema=_RAW)
    op.drop_index("ix_gm_res_run_status", table_name="gmaps_business_reservations", schema=_RAW)
    op.drop_table("gmaps_business_reservations", schema=_RAW)
    op.drop_table("gmaps_run_budgets", schema=_RAW)
    op.drop_index("ix_gm_search_page_run_tile_cat", table_name="gmaps_search_pages", schema=_RAW)
    op.drop_table("gmaps_search_pages", schema=_RAW)

    op.drop_column("gmaps_extraction_section_checkpoints", "partial_reason", schema=_RAW)
    op.drop_column("gmaps_scrape_tasks", "subdivision_reason", schema=_RAW)
    op.drop_column("gmaps_scrape_tasks", "coverage_status", schema=_RAW)
    op.drop_column("gmaps_scrape_tasks", "pagination_status", schema=_RAW)
    op.drop_column("gmaps_scrape_tasks", "parent_task_id", schema=_RAW)
    op.drop_column("gmaps_geo_tiles", "polygon_wkt", schema=_RAW)
    op.drop_column("gmaps_geo_tiles", "clipped_area_ratio", schema=_RAW)
