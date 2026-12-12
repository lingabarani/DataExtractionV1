"""Phase Stage 1 Google Maps tables: taxonomy_versions, taxonomy_entries, gmaps_geo_tiles, tasks, businesses.

Revision ID: 0008_phase_gmaps_stage1
Revises: 0007_phase14_serving
Create Date: 2026-12-11
"""

from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

from packages.database.domains import DatabaseDomain

revision: str = "0008_phase_gmaps_stage1"
down_revision: Union[str, Sequence[str], None] = "0007_phase14_serving"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_JSONType = sa.JSON().with_variant(postgresql.JSONB(astext_type=sa.Text()), "postgresql")


def upgrade() -> None:
    op.create_table(
        "taxonomy_versions",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("version_label", sa.String(length=80), nullable=False),
        sa.Column("source_filename", sa.String(length=255), nullable=False),
        sa.Column("file_sha256", sa.String(length=64), nullable=False),
        sa.Column("total_rows", sa.Integer(), nullable=False),
        sa.Column("main_categories_count", sa.Integer(), nullable=False),
        sa.Column("active_rows_count", sa.Integer(), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False),
        sa.Column("validation_warnings_json", _JSONType, nullable=False),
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
        sa.PrimaryKeyConstraint("id", name="pk_taxonomy_versions"),
        sa.UniqueConstraint("file_sha256", name="uq_tax_ver_file_sha"),
        sa.UniqueConstraint("version_label", name="uq_tax_ver_label"),
        schema=DatabaseDomain.SOURCE_REGISTRY.value,
    )
    op.create_index(
        "ix_tax_ver_active",
        "taxonomy_versions",
        ["is_active"],
        schema=DatabaseDomain.SOURCE_REGISTRY.value,
    )

    op.create_table(
        "taxonomy_entries",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("taxonomy_version_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("category_id", sa.String(length=40), nullable=False),
        sa.Column("category_name", sa.String(length=200), nullable=False),
        sa.Column("subcategory_id", sa.String(length=64), nullable=False),
        sa.Column("subcategory_name", sa.String(length=250), nullable=False),
        sa.Column("level_3_id", sa.String(length=64), nullable=False),
        sa.Column("level_3_name", sa.String(length=250), nullable=True),
        sa.Column("parent_category_id", sa.String(length=64), nullable=False),
        sa.Column("is_general_search", sa.Boolean(), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False),
        sa.Column("primary_search_query", sa.String(length=300), nullable=False),
        sa.Column("alternative_search_queries_json", _JSONType, nullable=False),
        sa.Column("synonyms_json", _JSONType, nullable=False),
        sa.Column("search_query_template", sa.String(length=300), nullable=True),
        sa.Column("search_query_es", sa.String(length=300), nullable=True),
        sa.Column("search_language", sa.String(length=32), nullable=False),
        sa.Column("country_applicability_json", _JSONType, nullable=False),
        sa.Column("google_places_type", sa.String(length=120), nullable=True),
        sa.Column("google_type_classification", sa.String(length=80), nullable=True),
        sa.Column("business_description", sa.Text(), nullable=True),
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
            ["taxonomy_version_id"],
            [f"{DatabaseDomain.SOURCE_REGISTRY.value}.taxonomy_versions.id"],
            name="fk_tax_entry_version_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_taxonomy_entries"),
        sa.UniqueConstraint(
            "taxonomy_version_id",
            "category_id",
            "subcategory_id",
            "level_3_id",
            name="uq_tax_entry_ver_cat_sub_l3",
        ),
        schema=DatabaseDomain.SOURCE_REGISTRY.value,
    )
    op.create_index(
        "ix_tax_entry_cat_id",
        "taxonomy_entries",
        ["category_id"],
        schema=DatabaseDomain.SOURCE_REGISTRY.value,
    )
    op.create_index(
        "ix_tax_entry_sub_id",
        "taxonomy_entries",
        ["subcategory_id"],
        schema=DatabaseDomain.SOURCE_REGISTRY.value,
    )
    op.create_index(
        "ix_tax_entry_parent_id",
        "taxonomy_entries",
        ["parent_category_id"],
        schema=DatabaseDomain.SOURCE_REGISTRY.value,
    )
    op.create_index(
        "ix_tax_entry_active",
        "taxonomy_entries",
        ["is_active"],
        schema=DatabaseDomain.SOURCE_REGISTRY.value,
    )

    op.create_table(
        "gmaps_geo_tiles",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("tile_id", sa.String(length=80), nullable=False),
        sa.Column("country_code", sa.String(length=8), nullable=False),
        sa.Column("state_code", sa.String(length=32), nullable=False),
        sa.Column("state_name", sa.String(length=120), nullable=False),
        sa.Column("row_idx", sa.Integer(), nullable=False),
        sa.Column("col_idx", sa.Integer(), nullable=False),
        sa.Column("min_lat", sa.Float(), nullable=False),
        sa.Column("max_lat", sa.Float(), nullable=False),
        sa.Column("min_lon", sa.Float(), nullable=False),
        sa.Column("max_lon", sa.Float(), nullable=False),
        sa.Column("center_lat", sa.Float(), nullable=False),
        sa.Column("center_lon", sa.Float(), nullable=False),
        sa.Column("radius_km", sa.Float(), nullable=False),
        sa.Column("overlap_km", sa.Float(), nullable=False),
        sa.Column("boundary_method", sa.String(length=40), nullable=False),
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
        sa.PrimaryKeyConstraint("id", name="pk_gmaps_geo_tiles"),
        sa.UniqueConstraint("tile_id", name="uq_gm_tile_id"),
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )
    op.create_index(
        "ix_gm_tile_country_state",
        "gmaps_geo_tiles",
        ["country_code", "state_code"],
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )

    op.create_table(
        "gmaps_scrape_tasks",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("run_id", sa.String(length=100), nullable=False),
        sa.Column("task_key", sa.String(length=220), nullable=False),
        sa.Column("source_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("taxonomy_entry_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("geo_tile_uuid", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("country_code", sa.String(length=8), nullable=False),
        sa.Column("state_code", sa.String(length=32), nullable=False),
        sa.Column("state_name", sa.String(length=120), nullable=False),
        sa.Column("category_id", sa.String(length=40), nullable=False),
        sa.Column("category_name", sa.String(length=200), nullable=False),
        sa.Column("subcategory_id", sa.String(length=64), nullable=False),
        sa.Column("subcategory_name", sa.String(length=250), nullable=False),
        sa.Column("level_3_id", sa.String(length=64), nullable=True),
        sa.Column("tile_id", sa.String(length=80), nullable=False),
        sa.Column("search_query", sa.String(length=350), nullable=False),
        sa.Column("search_language", sa.String(length=16), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("pages_fetched", sa.Integer(), nullable=False),
        sa.Column("records_discovered", sa.Integer(), nullable=False),
        sa.Column("zero_result_flag", sa.Boolean(), nullable=False),
        sa.Column("retry_count", sa.Integer(), nullable=False),
        sa.Column("cursor_token", sa.String(length=500), nullable=True),
        sa.Column("error_type", sa.String(length=80), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("response_metadata_json", _JSONType, nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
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
            ["source_id"],
            [f"{DatabaseDomain.SOURCE_REGISTRY.value}.sources.id"],
            name="fk_gm_task_source_id",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["taxonomy_entry_id"],
            [f"{DatabaseDomain.SOURCE_REGISTRY.value}.taxonomy_entries.id"],
            name="fk_gm_task_tax_entry_id",
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["geo_tile_uuid"],
            [f"{DatabaseDomain.RAW_EXTRACTION.value}.gmaps_geo_tiles.id"],
            name="fk_gm_task_geo_tile_id",
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_gmaps_scrape_tasks"),
        sa.UniqueConstraint("run_id", "task_key", name="uq_gm_task_run_key"),
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )
    op.create_index(
        "ix_gm_task_run_state_cat",
        "gmaps_scrape_tasks",
        ["run_id", "country_code", "state_code", "category_id"],
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )
    op.create_index(
        "ix_gm_task_status",
        "gmaps_scrape_tasks",
        ["status"],
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )
    op.create_index(
        "ix_gm_task_tile",
        "gmaps_scrape_tasks",
        ["tile_id"],
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )

    op.create_table(
        "gmaps_discovered_businesses",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("raw_observation_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("task_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("taxonomy_entry_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("source_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("run_id", sa.String(length=100), nullable=False),
        sa.Column("country_code", sa.String(length=8), nullable=False),
        sa.Column("state_code", sa.String(length=32), nullable=False),
        sa.Column("state_name", sa.String(length=120), nullable=False),
        sa.Column("category_id", sa.String(length=40), nullable=False),
        sa.Column("category_name", sa.String(length=200), nullable=False),
        sa.Column("subcategory_id", sa.String(length=64), nullable=False),
        sa.Column("subcategory_name", sa.String(length=250), nullable=False),
        sa.Column("level_3_id", sa.String(length=64), nullable=True),
        sa.Column("tile_id", sa.String(length=80), nullable=False),
        sa.Column("place_id", sa.String(length=255), nullable=False),
        sa.Column("cid", sa.String(length=120), nullable=True),
        sa.Column("ftid", sa.String(length=160), nullable=True),
        sa.Column("business_name", sa.String(length=350), nullable=False),
        sa.Column("primary_category", sa.String(length=180), nullable=True),
        sa.Column("additional_categories_json", _JSONType, nullable=False),
        sa.Column("address", sa.String(length=500), nullable=True),
        sa.Column("city", sa.String(length=150), nullable=True),
        sa.Column("postal_code", sa.String(length=32), nullable=True),
        sa.Column("latitude", sa.Float(), nullable=True),
        sa.Column("longitude", sa.Float(), nullable=True),
        sa.Column("phone", sa.String(length=64), nullable=True),
        sa.Column("international_phone", sa.String(length=64), nullable=True),
        sa.Column("website", sa.String(length=500), nullable=True),
        sa.Column("listing_url", sa.String(length=500), nullable=True),
        sa.Column("rating", sa.Float(), nullable=True),
        sa.Column("review_count", sa.Integer(), nullable=True),
        sa.Column("business_status", sa.String(length=64), nullable=True),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("opening_hours_json", _JSONType, nullable=True),
        sa.Column("price_info", sa.String(length=64), nullable=True),
        sa.Column("services_json", _JSONType, nullable=False),
        sa.Column("attributes_json", _JSONType, nullable=False),
        sa.Column("metadata_json", _JSONType, nullable=False),
        sa.Column(
            "collected_at",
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
            ["raw_observation_id"],
            [f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id"],
            name="fk_gm_biz_raw_obs_id",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["task_id"],
            [f"{DatabaseDomain.RAW_EXTRACTION.value}.gmaps_scrape_tasks.id"],
            name="fk_gm_biz_task_id",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["taxonomy_entry_id"],
            [f"{DatabaseDomain.SOURCE_REGISTRY.value}.taxonomy_entries.id"],
            name="fk_gm_biz_tax_entry_id",
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_gmaps_discovered_businesses"),
        sa.UniqueConstraint("task_id", "place_id", name="uq_gm_biz_task_place"),
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )
    op.create_index(
        "ix_gm_biz_geo_cat",
        "gmaps_discovered_businesses",
        ["country_code", "state_code", "category_id"],
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )
    op.create_index(
        "ix_gm_biz_place_id",
        "gmaps_discovered_businesses",
        ["place_id"],
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )
    op.create_index(
        "ix_gm_biz_run_id",
        "gmaps_discovered_businesses",
        ["run_id"],
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )
    op.create_index(
        "ix_gm_biz_subcat_id",
        "gmaps_discovered_businesses",
        ["subcategory_id"],
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )


def downgrade() -> None:
    op.drop_index("ix_gm_biz_subcat_id", table_name="gmaps_discovered_businesses", schema=DatabaseDomain.RAW_EXTRACTION.value)
    op.drop_index("ix_gm_biz_run_id", table_name="gmaps_discovered_businesses", schema=DatabaseDomain.RAW_EXTRACTION.value)
    op.drop_index("ix_gm_biz_place_id", table_name="gmaps_discovered_businesses", schema=DatabaseDomain.RAW_EXTRACTION.value)
    op.drop_index("ix_gm_biz_geo_cat", table_name="gmaps_discovered_businesses", schema=DatabaseDomain.RAW_EXTRACTION.value)
    op.drop_table("gmaps_discovered_businesses", schema=DatabaseDomain.RAW_EXTRACTION.value)

    op.drop_index("ix_gm_task_tile", table_name="gmaps_scrape_tasks", schema=DatabaseDomain.RAW_EXTRACTION.value)
    op.drop_index("ix_gm_task_status", table_name="gmaps_scrape_tasks", schema=DatabaseDomain.RAW_EXTRACTION.value)
    op.drop_index("ix_gm_task_run_state_cat", table_name="gmaps_scrape_tasks", schema=DatabaseDomain.RAW_EXTRACTION.value)
    op.drop_table("gmaps_scrape_tasks", schema=DatabaseDomain.RAW_EXTRACTION.value)

    op.drop_index("ix_gm_tile_country_state", table_name="gmaps_geo_tiles", schema=DatabaseDomain.RAW_EXTRACTION.value)
    op.drop_table("gmaps_geo_tiles", schema=DatabaseDomain.RAW_EXTRACTION.value)

    op.drop_index("ix_tax_entry_active", table_name="taxonomy_entries", schema=DatabaseDomain.SOURCE_REGISTRY.value)
    op.drop_index("ix_tax_entry_parent_id", table_name="taxonomy_entries", schema=DatabaseDomain.SOURCE_REGISTRY.value)
    op.drop_index("ix_tax_entry_sub_id", table_name="taxonomy_entries", schema=DatabaseDomain.SOURCE_REGISTRY.value)
    op.drop_index("ix_tax_entry_cat_id", table_name="taxonomy_entries", schema=DatabaseDomain.SOURCE_REGISTRY.value)
    op.drop_table("taxonomy_entries", schema=DatabaseDomain.SOURCE_REGISTRY.value)

    op.drop_index("ix_tax_ver_active", table_name="taxonomy_versions", schema=DatabaseDomain.SOURCE_REGISTRY.value)
    op.drop_table("taxonomy_versions", schema=DatabaseDomain.SOURCE_REGISTRY.value)
