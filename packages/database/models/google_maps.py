"""Google Maps Stage 1 taxonomy, internal geo tiles, scrape tasks, and business discovery models."""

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
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from packages.database.base import Base, TimestampMixin
from packages.database.domains import DatabaseDomain

_JSONType = JSON().with_variant(JSONB(), "postgresql")


class TaxonomyImportVersion(Base, TimestampMixin):
    """Tracks imported B2B taxonomy CSV snapshots to support versioning without duplicates."""

    __tablename__ = "taxonomy_versions"
    __table_args__ = (
        UniqueConstraint("file_sha256", name="uq_tax_ver_file_sha"),
        UniqueConstraint("version_label", name="uq_tax_ver_label"),
        Index("ix_tax_ver_active", "is_active"),
        {"schema": DatabaseDomain.SOURCE_REGISTRY.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    version_label: Mapped[str] = mapped_column(String(80), nullable=False)
    source_filename: Mapped[str] = mapped_column(String(255), nullable=False)
    file_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    total_rows: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    main_categories_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    active_rows_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    validation_warnings_json: Mapped[list[str]] = mapped_column(
        _JSONType, nullable=False, default=list
    )


class TaxonomyEntry(Base, TimestampMixin):
    """Normalized Google Maps B2B taxonomy hierarchy (Main Category, General, Subcategory, L3)."""

    __tablename__ = "taxonomy_entries"
    __table_args__ = (
        UniqueConstraint(
            "taxonomy_version_id",
            "category_id",
            "subcategory_id",
            "level_3_id",
            name="uq_tax_entry_ver_cat_sub_l3",
        ),
        Index("ix_tax_entry_cat_id", "category_id"),
        Index("ix_tax_entry_sub_id", "subcategory_id"),
        Index("ix_tax_entry_parent_id", "parent_category_id"),
        Index("ix_tax_entry_active", "is_active"),
        {"schema": DatabaseDomain.SOURCE_REGISTRY.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    taxonomy_version_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.SOURCE_REGISTRY.value}.taxonomy_versions.id",
            name="fk_tax_entry_version_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    category_id: Mapped[str] = mapped_column(String(40), nullable=False)
    category_name: Mapped[str] = mapped_column(String(200), nullable=False)
    subcategory_id: Mapped[str] = mapped_column(String(64), nullable=False)
    subcategory_name: Mapped[str] = mapped_column(String(250), nullable=False)
    level_3_id: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    level_3_name: Mapped[str | None] = mapped_column(String(250), nullable=True)
    parent_category_id: Mapped[str] = mapped_column(String(64), nullable=False)
    is_general_search: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    primary_search_query: Mapped[str] = mapped_column(String(300), nullable=False)
    alternative_search_queries_json: Mapped[list[str]] = mapped_column(
        _JSONType, nullable=False, default=list
    )
    synonyms_json: Mapped[list[str]] = mapped_column(_JSONType, nullable=False, default=list)
    search_query_template: Mapped[str | None] = mapped_column(String(300), nullable=True)
    search_query_es: Mapped[str | None] = mapped_column(String(300), nullable=True)
    search_language: Mapped[str] = mapped_column(String(32), nullable=False, default="en")
    country_applicability_json: Mapped[list[str]] = mapped_column(
        _JSONType, nullable=False, default=list
    )
    google_places_type: Mapped[str | None] = mapped_column(String(120), nullable=True)
    google_type_classification: Mapped[str | None] = mapped_column(String(80), nullable=True)
    business_description: Mapped[str | None] = mapped_column(Text, nullable=True)
    metadata_json: Mapped[dict[str, Any]] = mapped_column(_JSONType, nullable=False, default=dict)


class GoogleMapsGeoTile(Base, TimestampMixin):
    """Internal geographic coverage tiles per country/state (hidden from visible storage tree)."""

    __tablename__ = "gmaps_geo_tiles"
    __table_args__ = (
        UniqueConstraint("tile_id", name="uq_gm_tile_id"),
        Index("ix_gm_tile_country_state", "country_code", "state_code"),
        {"schema": DatabaseDomain.RAW_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    tile_id: Mapped[str] = mapped_column(String(80), nullable=False)
    country_code: Mapped[str] = mapped_column(String(8), nullable=False)
    state_code: Mapped[str] = mapped_column(String(32), nullable=False)
    state_name: Mapped[str] = mapped_column(String(120), nullable=False)
    row_idx: Mapped[int] = mapped_column(Integer, nullable=False)
    col_idx: Mapped[int] = mapped_column(Integer, nullable=False)
    min_lat: Mapped[float] = mapped_column(Float, nullable=False)
    max_lat: Mapped[float] = mapped_column(Float, nullable=False)
    min_lon: Mapped[float] = mapped_column(Float, nullable=False)
    max_lon: Mapped[float] = mapped_column(Float, nullable=False)
    center_lat: Mapped[float] = mapped_column(Float, nullable=False)
    center_lon: Mapped[float] = mapped_column(Float, nullable=False)
    radius_km: Mapped[float] = mapped_column(Float, nullable=False)
    overlap_km: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    boundary_method: Mapped[str] = mapped_column(
        String(40), nullable=False, default="polygon_grid"
    )
    clipped_area_ratio: Mapped[float] = mapped_column(Float, nullable=False, default=1.0)
    polygon_wkt: Mapped[str | None] = mapped_column(Text, nullable=True)
    metadata_json: Mapped[dict[str, Any]] = mapped_column(_JSONType, nullable=False, default=dict)


class GoogleMapsScrapeTask(Base, TimestampMixin):
    """Checkpointed execution task tracking one (state, category/subcat/L3, internal tile) unit."""

    __tablename__ = "gmaps_scrape_tasks"
    __table_args__ = (
        UniqueConstraint("run_id", "task_key", name="uq_gm_task_run_key"),
        Index("ix_gm_task_run_state_cat", "run_id", "country_code", "state_code", "category_id"),
        Index("ix_gm_task_status", "status"),
        Index("ix_gm_task_tile", "tile_id"),
        {"schema": DatabaseDomain.RAW_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    run_id: Mapped[str] = mapped_column(String(100), nullable=False)
    task_key: Mapped[str] = mapped_column(String(220), nullable=False)
    source_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.SOURCE_REGISTRY.value}.sources.id",
            name="fk_gm_task_source_id",
            ondelete="RESTRICT",
        ),
        nullable=False,
    )
    taxonomy_entry_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.SOURCE_REGISTRY.value}.taxonomy_entries.id",
            name="fk_gm_task_tax_entry_id",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    taxonomy_version_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.SOURCE_REGISTRY.value}.taxonomy_versions.id",
            name="fk_gm_task_tax_version_id",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    geo_tile_uuid: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.gmaps_geo_tiles.id",
            name="fk_gm_task_geo_tile_id",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    country_code: Mapped[str] = mapped_column(String(8), nullable=False)
    state_code: Mapped[str] = mapped_column(String(32), nullable=False)
    state_name: Mapped[str] = mapped_column(String(120), nullable=False)
    category_id: Mapped[str] = mapped_column(String(40), nullable=False)
    category_name: Mapped[str] = mapped_column(String(200), nullable=False)
    subcategory_id: Mapped[str] = mapped_column(String(64), nullable=False)
    subcategory_name: Mapped[str] = mapped_column(String(250), nullable=False)
    level_3_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    tile_id: Mapped[str] = mapped_column(String(80), nullable=False)
    search_query: Mapped[str] = mapped_column(String(350), nullable=False)
    search_language: Mapped[str] = mapped_column(String(16), nullable=False, default="en")
    parent_task_id: Mapped[uuid.UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
    pagination_status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
    coverage_status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
    subdivision_reason: Mapped[str | None] = mapped_column(String(80), nullable=True)
    pages_fetched: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    records_discovered: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    zero_result_flag: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    retry_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    cursor_token: Mapped[str | None] = mapped_column(String(500), nullable=True)
    error_type: Mapped[str | None] = mapped_column(String(80), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    response_metadata_json: Mapped[dict[str, Any]] = mapped_column(
        _JSONType, nullable=False, default=dict
    )
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class GoogleMapsDiscoveredBusiness(Base, TimestampMixin):
    """Parsed Stage 1 Google Maps business record linked to raw observation & taxonomy."""

    __tablename__ = "gmaps_discovered_businesses"
    __table_args__ = (
        UniqueConstraint("task_id", "place_id", name="uq_gm_biz_task_place"),
        Index("ix_gm_biz_geo_cat", "country_code", "state_code", "category_id"),
        Index("ix_gm_biz_place_id", "place_id"),
        Index("ix_gm_biz_run_id", "run_id"),
        Index("ix_gm_biz_subcat_id", "subcategory_id"),
        {"schema": DatabaseDomain.RAW_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    raw_observation_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id",
            name="fk_gm_biz_raw_obs_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    task_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.gmaps_scrape_tasks.id",
            name="fk_gm_biz_task_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    taxonomy_entry_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.SOURCE_REGISTRY.value}.taxonomy_entries.id",
            name="fk_gm_biz_tax_entry_id",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    source_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    run_id: Mapped[str] = mapped_column(String(100), nullable=False)
    country_code: Mapped[str] = mapped_column(String(8), nullable=False)
    state_code: Mapped[str] = mapped_column(String(32), nullable=False)
    state_name: Mapped[str] = mapped_column(String(120), nullable=False)
    category_id: Mapped[str] = mapped_column(String(40), nullable=False)
    category_name: Mapped[str] = mapped_column(String(200), nullable=False)
    subcategory_id: Mapped[str] = mapped_column(String(64), nullable=False)
    subcategory_name: Mapped[str] = mapped_column(String(250), nullable=False)
    level_3_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    tile_id: Mapped[str] = mapped_column(String(80), nullable=False)
    place_id: Mapped[str] = mapped_column(String(255), nullable=False)
    cid: Mapped[str | None] = mapped_column(String(120), nullable=True)
    ftid: Mapped[str | None] = mapped_column(String(160), nullable=True)
    business_name: Mapped[str] = mapped_column(String(350), nullable=False)
    primary_category: Mapped[str | None] = mapped_column(String(180), nullable=True)
    additional_categories_json: Mapped[list[str]] = mapped_column(
        _JSONType, nullable=False, default=list
    )
    address: Mapped[str | None] = mapped_column(String(500), nullable=True)
    city: Mapped[str | None] = mapped_column(String(150), nullable=True)
    postal_code: Mapped[str | None] = mapped_column(String(32), nullable=True)
    latitude: Mapped[float | None] = mapped_column(Float, nullable=True)
    longitude: Mapped[float | None] = mapped_column(Float, nullable=True)
    phone: Mapped[str | None] = mapped_column(String(64), nullable=True)
    international_phone: Mapped[str | None] = mapped_column(String(64), nullable=True)
    website: Mapped[str | None] = mapped_column(String(500), nullable=True)
    listing_url: Mapped[str | None] = mapped_column(String(500), nullable=True)
    rating: Mapped[float | None] = mapped_column(Float, nullable=True)
    review_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    business_status: Mapped[str | None] = mapped_column(String(64), nullable=True)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    business_type: Mapped[str | None] = mapped_column(String(120), nullable=True)
    establishment_info: Mapped[str | None] = mapped_column(String(200), nullable=True)
    street_address: Mapped[str | None] = mapped_column(String(300), nullable=True)
    street_number: Mapped[str | None] = mapped_column(String(64), nullable=True)
    street_name: Mapped[str | None] = mapped_column(String(220), nullable=True)
    county_district: Mapped[str | None] = mapped_column(String(150), nullable=True)
    location_map_url: Mapped[str | None] = mapped_column(String(500), nullable=True)
    plus_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    branch_info: Mapped[str | None] = mapped_column(String(200), nullable=True)
    additional_phones_json: Mapped[list[str]] = mapped_column(
        _JSONType, nullable=False, default=list
    )
    appointment_url: Mapped[str | None] = mapped_column(String(500), nullable=True)
    booking_url: Mapped[str | None] = mapped_column(String(500), nullable=True)
    contact_url: Mapped[str | None] = mapped_column(String(500), nullable=True)
    emails_json: Mapped[list[str]] = mapped_column(_JSONType, nullable=False, default=list)
    opening_hours_json: Mapped[dict[str, Any] | None] = mapped_column(_JSONType, nullable=True)
    timezone: Mapped[str | None] = mapped_column(String(80), nullable=True)
    is_open_now: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    temporarily_closed: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    permanently_closed: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    special_hours_json: Mapped[list[dict[str, Any]]] = mapped_column(
        _JSONType, nullable=False, default=list
    )
    holiday_hours_json: Mapped[list[dict[str, Any]]] = mapped_column(
        _JSONType, nullable=False, default=list
    )
    rating_distribution_json: Mapped[dict[str, int]] = mapped_column(
        _JSONType, nullable=False, default=dict
    )
    price_info: Mapped[str | None] = mapped_column(String(64), nullable=True)
    services_json: Mapped[list[str]] = mapped_column(_JSONType, nullable=False, default=list)
    attributes_json: Mapped[dict[str, Any]] = mapped_column(_JSONType, nullable=False, default=dict)
    popular_times_json: Mapped[dict[str, Any] | None] = mapped_column(_JSONType, nullable=True)
    live_busyness_json: Mapped[dict[str, Any] | None] = mapped_column(_JSONType, nullable=True)
    questions_answers_json: Mapped[list[dict[str, Any]]] = mapped_column(
        _JSONType, nullable=False, default=list
    )
    highlights_json: Mapped[list[str]] = mapped_column(_JSONType, nullable=False, default=list)
    announcements_json: Mapped[list[dict[str, Any]]] = mapped_column(
        _JSONType, nullable=False, default=list
    )
    related_businesses_json: Mapped[list[dict[str, Any]]] = mapped_column(
        _JSONType, nullable=False, default=list
    )
    metadata_json: Mapped[dict[str, Any]] = mapped_column(_JSONType, nullable=False, default=dict)
    detail_extraction_status: Mapped[str] = mapped_column(
        String(32), nullable=False, default="pending"
    )
    completeness_percent: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    section_statuses_json: Mapped[dict[str, str]] = mapped_column(
        _JSONType, nullable=False, default=dict
    )
    extraction_metrics_json: Mapped[dict[str, Any]] = mapped_column(
        _JSONType, nullable=False, default=dict
    )
    detail_raw_observation_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id",
            name="fk_gm_biz_detail_raw_obs_id",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    extracted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    csv_export_status: Mapped[str] = mapped_column(
        String(32), nullable=False, default="pending"
    )
    csv_exported_sections_json: Mapped[list[str]] = mapped_column(
        _JSONType, nullable=False, default=list
    )
    collected_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )


class GoogleMapsBusinessReview(Base, TimestampMixin):
    """Individual paginated customer review linked to a discovered Google Maps business."""

    __tablename__ = "gmaps_business_reviews"
    __table_args__ = (
        UniqueConstraint("discovered_business_id", "review_id", name="uq_gm_rev_biz_rev_id"),
        Index("ix_gm_rev_place_id", "place_id"),
        Index("ix_gm_rev_run_id", "run_id"),
        {"schema": DatabaseDomain.RAW_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    discovered_business_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.gmaps_discovered_businesses.id",
            name="fk_gm_rev_biz_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    raw_observation_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id",
            name="fk_gm_rev_raw_obs_id",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    source_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    run_id: Mapped[str] = mapped_column(String(100), nullable=False)
    task_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    taxonomy_entry_id: Mapped[uuid.UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    place_id: Mapped[str] = mapped_column(String(255), nullable=False)
    review_id: Mapped[str] = mapped_column(String(200), nullable=False)
    reviewer_name: Mapped[str | None] = mapped_column(String(200), nullable=True)
    reviewer_profile_url: Mapped[str | None] = mapped_column(String(500), nullable=True)
    reviewer_profile_id: Mapped[str | None] = mapped_column(String(120), nullable=True)
    review_text: Mapped[str | None] = mapped_column(Text, nullable=True)
    star_rating: Mapped[float | None] = mapped_column(Float, nullable=True)
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    relative_time: Mapped[str | None] = mapped_column(String(100), nullable=True)
    review_language: Mapped[str | None] = mapped_column(String(24), nullable=True)
    reviewer_photos_json: Mapped[list[str]] = mapped_column(_JSONType, nullable=False, default=list)
    likes_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    owner_response: Mapped[str | None] = mapped_column(Text, nullable=True)
    owner_response_date: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    review_url: Mapped[str | None] = mapped_column(String(500), nullable=True)
    page_number: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    collected_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )
    extracted_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )


class GoogleMapsBusinessService(Base, TimestampMixin):
    """Structured service offered by a discovered Google Maps business."""

    __tablename__ = "gmaps_business_services"
    __table_args__ = (
        UniqueConstraint(
            "discovered_business_id",
            "service_category",
            "service_name",
            name="uq_gm_svc_biz_cat_name",
        ),
        Index("ix_gm_svc_place_id", "place_id"),
        {"schema": DatabaseDomain.RAW_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    discovered_business_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.gmaps_discovered_businesses.id",
            name="fk_gm_svc_biz_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    raw_observation_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id",
            name="fk_gm_svc_raw_obs_id",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    source_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    run_id: Mapped[str] = mapped_column(String(100), nullable=False)
    task_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    taxonomy_entry_id: Mapped[uuid.UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    place_id: Mapped[str] = mapped_column(String(255), nullable=False)
    service_name: Mapped[str] = mapped_column(String(250), nullable=False)
    service_description: Mapped[str | None] = mapped_column(Text, nullable=True)
    service_category: Mapped[str] = mapped_column(String(180), nullable=False, default="")
    price_info: Mapped[str | None] = mapped_column(String(100), nullable=True)
    service_url: Mapped[str | None] = mapped_column(String(500), nullable=True)
    booking_info: Mapped[str | None] = mapped_column(String(300), nullable=True)
    collected_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )
    extracted_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )


class GoogleMapsBusinessProduct(Base, TimestampMixin):
    """Structured product or menu entry for a discovered Google Maps business."""

    __tablename__ = "gmaps_business_products"
    __table_args__ = (
        UniqueConstraint(
            "discovered_business_id",
            "product_category",
            "product_name",
            name="uq_gm_prod_biz_cat_name",
        ),
        Index("ix_gm_prod_place_id", "place_id"),
        {"schema": DatabaseDomain.RAW_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    discovered_business_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.gmaps_discovered_businesses.id",
            name="fk_gm_prod_biz_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    raw_observation_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id",
            name="fk_gm_prod_raw_obs_id",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    source_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    run_id: Mapped[str] = mapped_column(String(100), nullable=False)
    task_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    taxonomy_entry_id: Mapped[uuid.UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    place_id: Mapped[str] = mapped_column(String(255), nullable=False)
    product_name: Mapped[str] = mapped_column(String(250), nullable=False)
    product_description: Mapped[str | None] = mapped_column(Text, nullable=True)
    product_category: Mapped[str] = mapped_column(String(180), nullable=False, default="")
    price_text: Mapped[str | None] = mapped_column(String(100), nullable=True)
    currency: Mapped[str | None] = mapped_column(String(16), nullable=True)
    image_url: Mapped[str | None] = mapped_column(String(500), nullable=True)
    product_url: Mapped[str | None] = mapped_column(String(500), nullable=True)
    is_menu_item: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    collected_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )
    extracted_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )


class GoogleMapsBusinessAttribute(Base, TimestampMixin):
    """Flexible key-value facility/payment/accessibility attributes for a business."""

    __tablename__ = "gmaps_business_attributes"
    __table_args__ = (
        UniqueConstraint(
            "discovered_business_id",
            "attribute_group",
            "attribute_key",
            name="uq_gm_attr_biz_grp_key",
        ),
        Index("ix_gm_attr_place_id", "place_id"),
        {"schema": DatabaseDomain.RAW_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    discovered_business_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.gmaps_discovered_businesses.id",
            name="fk_gm_attr_biz_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    raw_observation_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id",
            name="fk_gm_attr_raw_obs_id",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    source_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    run_id: Mapped[str] = mapped_column(String(100), nullable=False)
    task_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    taxonomy_entry_id: Mapped[uuid.UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    place_id: Mapped[str] = mapped_column(String(255), nullable=False)
    attribute_group: Mapped[str] = mapped_column(String(120), nullable=False, default="general")
    attribute_key: Mapped[str] = mapped_column(String(180), nullable=False)
    attribute_value: Mapped[str] = mapped_column(Text, nullable=False)
    collected_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )
    extracted_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )


class GoogleMapsBusinessMedia(Base, TimestampMixin):
    """Categorized photo/media metadata indexed for a discovered Google Maps business."""

    __tablename__ = "gmaps_business_media"
    __table_args__ = (
        UniqueConstraint("discovered_business_id", "photo_id", name="uq_gm_media_biz_photo_id"),
        Index("ix_gm_media_place_id", "place_id"),
        {"schema": DatabaseDomain.RAW_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    discovered_business_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.gmaps_discovered_businesses.id",
            name="fk_gm_media_biz_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    raw_observation_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id",
            name="fk_gm_media_raw_obs_id",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    source_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    run_id: Mapped[str] = mapped_column(String(100), nullable=False)
    task_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    taxonomy_entry_id: Mapped[uuid.UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    place_id: Mapped[str] = mapped_column(String(255), nullable=False)
    photo_id: Mapped[str] = mapped_column(String(200), nullable=False)
    photo_url: Mapped[str] = mapped_column(String(800), nullable=False)
    photo_category: Mapped[str] = mapped_column(String(32), nullable=False, default="other")
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    source_name: Mapped[str] = mapped_column(String(80), nullable=False, default="google_maps_places")
    collected_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )
    extracted_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )


class GoogleMapsSectionCheckpoint(Base, TimestampMixin):
    """Section-level extraction status, pagination cursor, and retry telemetry per business."""

    __tablename__ = "gmaps_extraction_section_checkpoints"
    __table_args__ = (
        UniqueConstraint(
            "discovered_business_id",
            "section_name",
            name="uq_gm_sec_chk_biz_section",
        ),
        Index("ix_gm_sec_chk_run_section", "run_id", "section_name"),
        Index("ix_gm_sec_chk_place_id", "place_id"),
        {"schema": DatabaseDomain.RAW_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    discovered_business_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.gmaps_discovered_businesses.id",
            name="fk_gm_sec_chk_biz_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    run_id: Mapped[str] = mapped_column(String(100), nullable=False)
    task_id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    place_id: Mapped[str] = mapped_column(String(255), nullable=False)
    section_name: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
    partial_reason: Mapped[str | None] = mapped_column(String(64), nullable=True)
    available_records: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    collected_records: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    pages_processed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    failed_pages: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    next_cursor_token: Mapped[str | None] = mapped_column(String(500), nullable=True)
    retry_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_collected_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )


class GoogleMapsSearchPage(Base, TimestampMixin):
    """Per-page search pagination ledger for Google Maps tile/category searches."""

    __tablename__ = "gmaps_search_pages"
    __table_args__ = (
        UniqueConstraint("search_task_id", "page_number", name="uq_gm_search_page_task_num"),
        Index("ix_gm_search_page_run_tile_cat", "run_id", "tile_id", "category_id"),
        {"schema": DatabaseDomain.RAW_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    search_task_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.gmaps_scrape_tasks.id",
            name="fk_gm_search_page_task_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    raw_observation_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id",
            name="fk_gm_search_page_raw_obs_id",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    run_id: Mapped[str] = mapped_column(String(100), nullable=False)
    tile_id: Mapped[str] = mapped_column(String(80), nullable=False)
    category_id: Mapped[str] = mapped_column(String(40), nullable=False)
    page_number: Mapped[int] = mapped_column(Integer, nullable=False)
    offset_or_cursor: Mapped[str | None] = mapped_column(String(255), nullable=True)
    requested_count: Mapped[int] = mapped_column(Integer, nullable=False, default=20)
    returned_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    http_status: Mapped[int] = mapped_column(Integer, nullable=False, default=200)
    response_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    pagination_status: Mapped[str] = mapped_column(String(32), nullable=False, default="confirmed_end")
    has_more: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    collected_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )


class GoogleMapsRunBudget(Base, TimestampMixin):
    """Transactional DB-backed budget counter for atomic cross-worker business reservation."""

    __tablename__ = "gmaps_run_budgets"
    __table_args__ = (
        UniqueConstraint("run_id", "scope_key", name="uq_gm_budget_run_scope"),
        {"schema": DatabaseDomain.RAW_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    run_id: Mapped[str] = mapped_column(String(100), nullable=False)
    scope_key: Mapped[str] = mapped_column(String(120), nullable=False, default="global")
    max_businesses: Mapped[int | None] = mapped_column(Integer, nullable=True)
    reserved_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)


class GoogleMapsBusinessReservation(Base, TimestampMixin):
    """Atomic, idempotent per-business extraction reservation across concurrent workers."""

    __tablename__ = "gmaps_business_reservations"
    __table_args__ = (
        UniqueConstraint("run_id", "category_id", "place_id", name="uq_gm_res_run_cat_place"),
        Index("ix_gm_res_run_status", "run_id", "status"),
        {"schema": DatabaseDomain.RAW_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    run_id: Mapped[str] = mapped_column(String(100), nullable=False)
    country_code: Mapped[str] = mapped_column(String(8), nullable=False)
    state_code: Mapped[str] = mapped_column(String(32), nullable=False)
    category_id: Mapped[str] = mapped_column(String(40), nullable=False)
    place_id: Mapped[str] = mapped_column(String(255), nullable=False)
    cid: Mapped[str | None] = mapped_column(String(80), nullable=True)
    task_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.gmaps_scrape_tasks.id",
            name="fk_gm_res_task_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    discovered_business_id: Mapped[uuid.UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    worker_id: Mapped[str | None] = mapped_column(String(120), nullable=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="reserved")


class GoogleMapsCsvExportLedger(Base, TimestampMixin):
    """Recoverable per-file CSV export ledger and reconciliation state."""

    __tablename__ = "gmaps_csv_export_ledger"
    __table_args__ = (
        UniqueConstraint("discovered_business_id", "csv_filename", name="uq_gm_csv_ledger_biz_file"),
        Index("ix_gm_csv_ledger_run_cat", "run_id", "country_code", "state_code", "category_id"),
        {"schema": DatabaseDomain.RAW_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    run_id: Mapped[str] = mapped_column(String(100), nullable=False)
    discovered_business_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.RAW_EXTRACTION.value}.gmaps_discovered_businesses.id",
            name="fk_gm_csv_ledger_biz_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    country_code: Mapped[str] = mapped_column(String(8), nullable=False)
    state_code: Mapped[str] = mapped_column(String(32), nullable=False)
    category_id: Mapped[str] = mapped_column(String(40), nullable=False)
    csv_filename: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
    row_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    file_path: Mapped[str | None] = mapped_column(String(500), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    exported_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
