"""Add Stage 1 Google Maps deep business details, paginated reviews, services, products, attributes, media, and section checkpoints.

Revision ID: 0009_gmaps_deep_extraction
Revises: 0008_phase_gmaps_stage1
Create Date: 2026-12-12
"""

from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

from packages.database.domains import DatabaseDomain

revision: str = "0009_gmaps_deep_extraction"
down_revision: Union[str, Sequence[str], None] = "0008_phase_gmaps_stage1"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_JSONType = sa.JSON().with_variant(postgresql.JSONB(astext_type=sa.Text()), "postgresql")
_RAW = DatabaseDomain.RAW_EXTRACTION.value


def upgrade() -> None:
    # 1. Extend gmaps_discovered_businesses without dropping/overwriting existing columns or rows
    op.add_column("gmaps_discovered_businesses", sa.Column("business_type", sa.String(length=120), nullable=True), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("establishment_info", sa.String(length=200), nullable=True), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("street_address", sa.String(length=300), nullable=True), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("street_number", sa.String(length=64), nullable=True), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("street_name", sa.String(length=220), nullable=True), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("county_district", sa.String(length=150), nullable=True), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("location_map_url", sa.String(length=500), nullable=True), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("plus_code", sa.String(length=64), nullable=True), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("branch_info", sa.String(length=200), nullable=True), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("additional_phones_json", _JSONType, server_default=sa.text("'[]'"), nullable=False), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("appointment_url", sa.String(length=500), nullable=True), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("booking_url", sa.String(length=500), nullable=True), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("contact_url", sa.String(length=500), nullable=True), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("emails_json", _JSONType, server_default=sa.text("'[]'"), nullable=False), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("timezone", sa.String(length=80), nullable=True), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("is_open_now", sa.Boolean(), nullable=True), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("temporarily_closed", sa.Boolean(), nullable=True), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("permanently_closed", sa.Boolean(), nullable=True), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("special_hours_json", _JSONType, server_default=sa.text("'[]'"), nullable=False), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("holiday_hours_json", _JSONType, server_default=sa.text("'[]'"), nullable=False), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("rating_distribution_json", _JSONType, server_default=sa.text("'{}'"), nullable=False), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("popular_times_json", _JSONType, nullable=True), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("live_busyness_json", _JSONType, nullable=True), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("questions_answers_json", _JSONType, server_default=sa.text("'[]'"), nullable=False), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("highlights_json", _JSONType, server_default=sa.text("'[]'"), nullable=False), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("announcements_json", _JSONType, server_default=sa.text("'[]'"), nullable=False), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("related_businesses_json", _JSONType, server_default=sa.text("'[]'"), nullable=False), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("detail_extraction_status", sa.String(length=32), server_default="pending", nullable=False), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("completeness_percent", sa.Float(), server_default="0", nullable=False), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("section_statuses_json", _JSONType, server_default=sa.text("'{}'"), nullable=False), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("extraction_metrics_json", _JSONType, server_default=sa.text("'{}'"), nullable=False), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("detail_raw_observation_id", sa.Uuid(as_uuid=True), nullable=True), schema=_RAW)
    op.add_column("gmaps_discovered_businesses", sa.Column("extracted_at", sa.DateTime(timezone=True), nullable=True), schema=_RAW)
    op.create_foreign_key(
        "fk_gm_biz_detail_raw_obs_id",
        "gmaps_discovered_businesses",
        "raw_observations",
        ["detail_raw_observation_id"],
        ["id"],
        source_schema=_RAW,
        referent_schema=_RAW,
        ondelete="SET NULL",
    )

    # 2. Reviews table
    op.create_table(
        "gmaps_business_reviews",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("discovered_business_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("raw_observation_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("source_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("run_id", sa.String(length=100), nullable=False),
        sa.Column("task_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("taxonomy_entry_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("place_id", sa.String(length=255), nullable=False),
        sa.Column("review_id", sa.String(length=200), nullable=False),
        sa.Column("reviewer_name", sa.String(length=200), nullable=True),
        sa.Column("reviewer_profile_url", sa.String(length=500), nullable=True),
        sa.Column("reviewer_profile_id", sa.String(length=120), nullable=True),
        sa.Column("review_text", sa.Text(), nullable=True),
        sa.Column("star_rating", sa.Float(), nullable=True),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("relative_time", sa.String(length=100), nullable=True),
        sa.Column("review_language", sa.String(length=24), nullable=True),
        sa.Column("reviewer_photos_json", _JSONType, nullable=False),
        sa.Column("likes_count", sa.Integer(), nullable=True),
        sa.Column("owner_response", sa.Text(), nullable=True),
        sa.Column("owner_response_date", sa.DateTime(timezone=True), nullable=True),
        sa.Column("review_url", sa.String(length=500), nullable=True),
        sa.Column("page_number", sa.Integer(), nullable=False),
        sa.Column("collected_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("extracted_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.ForeignKeyConstraint(["discovered_business_id"], [f"{_RAW}.gmaps_discovered_businesses.id"], name="fk_gm_rev_biz_id", ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["raw_observation_id"], [f"{_RAW}.raw_observations.id"], name="fk_gm_rev_raw_obs_id", ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id", name="pk_gmaps_business_reviews"),
        sa.UniqueConstraint("discovered_business_id", "review_id", name="uq_gm_rev_biz_rev_id"),
        schema=_RAW,
    )
    op.create_index("ix_gm_rev_place_id", "gmaps_business_reviews", ["place_id"], schema=_RAW)
    op.create_index("ix_gm_rev_run_id", "gmaps_business_reviews", ["run_id"], schema=_RAW)

    # 3. Services table
    op.create_table(
        "gmaps_business_services",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("discovered_business_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("raw_observation_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("source_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("run_id", sa.String(length=100), nullable=False),
        sa.Column("task_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("taxonomy_entry_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("place_id", sa.String(length=255), nullable=False),
        sa.Column("service_name", sa.String(length=250), nullable=False),
        sa.Column("service_description", sa.Text(), nullable=True),
        sa.Column("service_category", sa.String(length=180), nullable=False),
        sa.Column("price_info", sa.String(length=100), nullable=True),
        sa.Column("service_url", sa.String(length=500), nullable=True),
        sa.Column("booking_info", sa.String(length=300), nullable=True),
        sa.Column("collected_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("extracted_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.ForeignKeyConstraint(["discovered_business_id"], [f"{_RAW}.gmaps_discovered_businesses.id"], name="fk_gm_svc_biz_id", ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["raw_observation_id"], [f"{_RAW}.raw_observations.id"], name="fk_gm_svc_raw_obs_id", ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id", name="pk_gmaps_business_services"),
        sa.UniqueConstraint("discovered_business_id", "service_category", "service_name", name="uq_gm_svc_biz_cat_name"),
        schema=_RAW,
    )
    op.create_index("ix_gm_svc_place_id", "gmaps_business_services", ["place_id"], schema=_RAW)

    # 4. Products table
    op.create_table(
        "gmaps_business_products",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("discovered_business_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("raw_observation_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("source_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("run_id", sa.String(length=100), nullable=False),
        sa.Column("task_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("taxonomy_entry_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("place_id", sa.String(length=255), nullable=False),
        sa.Column("product_name", sa.String(length=250), nullable=False),
        sa.Column("product_description", sa.Text(), nullable=True),
        sa.Column("product_category", sa.String(length=180), nullable=False),
        sa.Column("price_text", sa.String(length=100), nullable=True),
        sa.Column("currency", sa.String(length=16), nullable=True),
        sa.Column("image_url", sa.String(length=500), nullable=True),
        sa.Column("product_url", sa.String(length=500), nullable=True),
        sa.Column("is_menu_item", sa.Boolean(), nullable=False),
        sa.Column("collected_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("extracted_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.ForeignKeyConstraint(["discovered_business_id"], [f"{_RAW}.gmaps_discovered_businesses.id"], name="fk_gm_prod_biz_id", ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["raw_observation_id"], [f"{_RAW}.raw_observations.id"], name="fk_gm_prod_raw_obs_id", ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id", name="pk_gmaps_business_products"),
        sa.UniqueConstraint("discovered_business_id", "product_category", "product_name", name="uq_gm_prod_biz_cat_name"),
        schema=_RAW,
    )
    op.create_index("ix_gm_prod_place_id", "gmaps_business_products", ["place_id"], schema=_RAW)

    # 5. Attributes table
    op.create_table(
        "gmaps_business_attributes",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("discovered_business_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("raw_observation_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("source_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("run_id", sa.String(length=100), nullable=False),
        sa.Column("task_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("taxonomy_entry_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("place_id", sa.String(length=255), nullable=False),
        sa.Column("attribute_group", sa.String(length=120), nullable=False),
        sa.Column("attribute_key", sa.String(length=180), nullable=False),
        sa.Column("attribute_value", sa.Text(), nullable=False),
        sa.Column("collected_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("extracted_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.ForeignKeyConstraint(["discovered_business_id"], [f"{_RAW}.gmaps_discovered_businesses.id"], name="fk_gm_attr_biz_id", ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["raw_observation_id"], [f"{_RAW}.raw_observations.id"], name="fk_gm_attr_raw_obs_id", ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id", name="pk_gmaps_business_attributes"),
        sa.UniqueConstraint("discovered_business_id", "attribute_group", "attribute_key", name="uq_gm_attr_biz_grp_key"),
        schema=_RAW,
    )
    op.create_index("ix_gm_attr_place_id", "gmaps_business_attributes", ["place_id"], schema=_RAW)

    # 6. Media / Photos table
    op.create_table(
        "gmaps_business_media",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("discovered_business_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("raw_observation_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("source_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("run_id", sa.String(length=100), nullable=False),
        sa.Column("task_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("taxonomy_entry_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("place_id", sa.String(length=255), nullable=False),
        sa.Column("photo_id", sa.String(length=200), nullable=False),
        sa.Column("photo_url", sa.String(length=800), nullable=False),
        sa.Column("photo_category", sa.String(length=32), nullable=False),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("source_name", sa.String(length=80), nullable=False),
        sa.Column("collected_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("extracted_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.ForeignKeyConstraint(["discovered_business_id"], [f"{_RAW}.gmaps_discovered_businesses.id"], name="fk_gm_media_biz_id", ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["raw_observation_id"], [f"{_RAW}.raw_observations.id"], name="fk_gm_media_raw_obs_id", ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id", name="pk_gmaps_business_media"),
        sa.UniqueConstraint("discovered_business_id", "photo_id", name="uq_gm_media_biz_photo_id"),
        schema=_RAW,
    )
    op.create_index("ix_gm_media_place_id", "gmaps_business_media", ["place_id"], schema=_RAW)

    # 7. Per-section extraction checkpoints table
    op.create_table(
        "gmaps_extraction_section_checkpoints",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("discovered_business_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("run_id", sa.String(length=100), nullable=False),
        sa.Column("task_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("place_id", sa.String(length=255), nullable=False),
        sa.Column("section_name", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("available_records", sa.Integer(), nullable=False),
        sa.Column("collected_records", sa.Integer(), nullable=False),
        sa.Column("pages_processed", sa.Integer(), nullable=False),
        sa.Column("failed_pages", sa.Integer(), nullable=False),
        sa.Column("next_cursor_token", sa.String(length=500), nullable=True),
        sa.Column("retry_count", sa.Integer(), nullable=False),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("last_collected_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.ForeignKeyConstraint(["discovered_business_id"], [f"{_RAW}.gmaps_discovered_businesses.id"], name="fk_gm_sec_chk_biz_id", ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id", name="pk_gmaps_extraction_section_checkpoints"),
        sa.UniqueConstraint("discovered_business_id", "section_name", name="uq_gm_sec_chk_biz_section"),
        schema=_RAW,
    )
    op.create_index("ix_gm_sec_chk_run_section", "gmaps_extraction_section_checkpoints", ["run_id", "section_name"], schema=_RAW)
    op.create_index("ix_gm_sec_chk_place_id", "gmaps_extraction_section_checkpoints", ["place_id"], schema=_RAW)


def downgrade() -> None:
    op.drop_index("ix_gm_sec_chk_place_id", table_name="gmaps_extraction_section_checkpoints", schema=_RAW)
    op.drop_index("ix_gm_sec_chk_run_section", table_name="gmaps_extraction_section_checkpoints", schema=_RAW)
    op.drop_table("gmaps_extraction_section_checkpoints", schema=_RAW)

    op.drop_index("ix_gm_media_place_id", table_name="gmaps_business_media", schema=_RAW)
    op.drop_table("gmaps_business_media", schema=_RAW)

    op.drop_index("ix_gm_attr_place_id", table_name="gmaps_business_attributes", schema=_RAW)
    op.drop_table("gmaps_business_attributes", schema=_RAW)

    op.drop_index("ix_gm_prod_place_id", table_name="gmaps_business_products", schema=_RAW)
    op.drop_table("gmaps_business_products", schema=_RAW)

    op.drop_index("ix_gm_svc_place_id", table_name="gmaps_business_services", schema=_RAW)
    op.drop_table("gmaps_business_services", schema=_RAW)

    op.drop_index("ix_gm_rev_run_id", table_name="gmaps_business_reviews", schema=_RAW)
    op.drop_index("ix_gm_rev_place_id", table_name="gmaps_business_reviews", schema=_RAW)
    op.drop_table("gmaps_business_reviews", schema=_RAW)

    op.drop_constraint("fk_gm_biz_detail_raw_obs_id", "gmaps_discovered_businesses", schema=_RAW, type_="foreignkey")
    for col in (
        "extracted_at",
        "detail_raw_observation_id",
        "extraction_metrics_json",
        "section_statuses_json",
        "completeness_percent",
        "detail_extraction_status",
        "related_businesses_json",
        "announcements_json",
        "highlights_json",
        "questions_answers_json",
        "live_busyness_json",
        "popular_times_json",
        "rating_distribution_json",
        "holiday_hours_json",
        "special_hours_json",
        "permanently_closed",
        "temporarily_closed",
        "is_open_now",
        "timezone",
        "emails_json",
        "contact_url",
        "booking_url",
        "appointment_url",
        "additional_phones_json",
        "branch_info",
        "plus_code",
        "location_map_url",
        "county_district",
        "street_name",
        "street_number",
        "street_address",
        "establishment_info",
        "business_type",
    ):
        op.drop_column("gmaps_discovered_businesses", col, schema=_RAW)
