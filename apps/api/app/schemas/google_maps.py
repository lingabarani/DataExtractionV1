"""Pydantic schemas for Google Maps Stage 1 Taxonomy, Progress Tracking, and Storage Hierarchy."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class TaxonomyImportResponse(BaseModel):
    version_id: str | None = None
    version_label: str
    file_sha256: str
    already_imported: bool
    total_rows: int
    main_categories_count: int
    general_rows_count: int
    subcategory_rows_count: int
    level3_rows_count: int
    active_rows_count: int
    inactive_rows_count: int
    warnings: list[str] = Field(default_factory=list)


class TaxonomyCategoryNode(BaseModel):
    category_id: str
    category_name: str
    active_targets_count: int
    general_query: str | None = None
    subcategories: list[dict[str, Any]] = Field(default_factory=list)


class TaxonomyCatalogResponse(BaseModel):
    version_label: str | None = None
    country_code: str
    categories_count: int
    categories: list[TaxonomyCategoryNode] = Field(default_factory=list)


class SubcategoryProgressItem(BaseModel):
    subcategory_id: str
    subcategory_name: str
    status: str
    total_tasks: int
    successful_tasks: int
    zero_result_tasks: int
    limit_reached_tasks: int = 0
    failed_tasks: int
    retried_tasks: int = 0
    retry_count: int
    businesses_discovered: int


class CategoryProgressItem(BaseModel):
    category_id: str
    category_name: str
    status: str
    total_tasks: int = 0
    total_discovered_businesses: int
    successful_tasks: int
    zero_result_tasks: int
    limit_reached_tasks: int = 0
    failed_tasks: int
    retried_tasks: int = 0
    retry_count: int
    last_updated: datetime | None = None
    subcategories: list[SubcategoryProgressItem] = Field(default_factory=list)


class StateProgressItem(BaseModel):
    country_code: str
    state_code: str
    state_name: str
    total_categories: int
    completed_categories: int
    pending_categories: int
    failed_categories: int
    total_discovered_businesses: int
    overall_progress_percent: float
    categories: list[CategoryProgressItem] = Field(default_factory=list)


class CountryProgressItem(BaseModel):
    country_code: str
    country_name: str
    total_states: int
    completed_states: int
    total_discovered_businesses: int
    overall_progress_percent: float
    states: list[StateProgressItem] = Field(default_factory=list)


class SearchCoverageMetrics(BaseModel):
    total_tasks: int = 0
    completed_tasks: int = 0
    zero_result_tasks: int = 0
    coverage_uncertain_tasks: int = 0
    max_depth_reached_tasks: int = 0
    failed_tasks: int = 0
    blocked_tasks: int = 0
    pending_tasks: int = 0
    subdivided_tasks: int = 0
    pages_fetched: int = 0
    search_coverage_percent: float = 0.0


class ExtractionCompletenessMetrics(BaseModel):
    total_businesses: int = 0
    unique_places: int = 0
    completed_businesses: int = 0
    partial_businesses: int = 0
    failed_businesses: int = 0
    blocked_businesses: int = 0
    pending_businesses: int = 0
    avg_completeness_percent: float = 0.0
    reviews_collected: int = 0


class StorageCompletenessMetrics(BaseModel):
    total_businesses_in_db: int = 0
    csv_exported_businesses: int = 0
    csv_pending_businesses: int = 0
    csv_failed_businesses: int = 0
    storage_completeness_percent: float = 0.0
    csv_files: dict[str, dict[str, int]] = Field(default_factory=dict)


class QuadtreeDiagnostics(BaseModel):
    run_id: str
    root_tasks: int = 0
    child_tasks: int = 0
    subdivided_tasks: int = 0
    coverage_uncertain_tasks: int = 0
    max_depth_reached_tasks: int = 0
    blocked_tasks: int = 0
    search_pages_recorded: int = 0
    subdivision_reasons: dict[str, int] = Field(default_factory=dict)


class CsvReconciliationResponse(BaseModel):
    run_id: str
    total_businesses_in_db: int = 0
    exported_businesses: int = 0
    pending_businesses: int = 0
    failed_businesses: int = 0
    partial_businesses: int = 0
    files: dict[str, dict[str, int]] = Field(default_factory=dict)


class RunProgressResponse(BaseModel):
    run_id: str
    countries: list[CountryProgressItem] = Field(default_factory=list)
    search_coverage: SearchCoverageMetrics | None = None
    extraction_completeness: ExtractionCompletenessMetrics | None = None
    storage_completeness: StorageCompletenessMetrics | None = None


class StorageCategoryNode(BaseModel):
    category_id: str
    category_name: str
    business_count: int


class StorageStateNode(BaseModel):
    state_code: str
    state_name: str
    business_count: int
    categories: list[StorageCategoryNode] = Field(default_factory=list)


class StorageCountryNode(BaseModel):
    country_code: str
    country_name: str
    business_count: int
    states: list[StorageStateNode] = Field(default_factory=list)


class DiscoveredBusinessItem(BaseModel):
    id: str
    run_id: str
    country_code: str
    state_code: str
    state_name: str
    category_id: str
    category_name: str
    subcategory_id: str
    subcategory_name: str
    place_id: str
    cid: str | None = None
    ftid: str | None = None
    business_name: str
    primary_category: str | None = None
    additional_categories: list[str] = Field(default_factory=list)
    address: str | None = None
    city: str | None = None
    postal_code: str | None = None
    latitude: float | None = None
    longitude: float | None = None
    phone: str | None = None
    international_phone: str | None = None
    website: str | None = None
    listing_url: str | None = None
    rating: float | None = None
    review_count: int | None = None
    business_status: str | None = None
    description: str | None = None
    price_info: str | None = None
    services: list[str] = Field(default_factory=list)
    detail_extraction_status: str = "pending"
    completeness_percent: float = 0.0
    csv_export_status: str = "pending"
    csv_exported_sections: list[str] = Field(default_factory=list)
    reviews_collected: int = 0
    services_collected: int = 0
    photos_indexed: int = 0
    collected_at: datetime


class DeepExtractionCounters(BaseModel):
    businesses_discovered: int = 0
    businesses_with_details: int = 0
    businesses_partially_extracted: int = 0
    businesses_fully_extracted: int = 0
    reviews_collected: int = 0
    services_collected: int = 0
    photos_indexed: int = 0
    failed_extraction_tasks: int = 0
    blocked_requests: int = 0
    csv_exports_completed: int = 0


class StorageHierarchyResponse(BaseModel):
    total_businesses: int
    countries: list[StorageCountryNode] = Field(default_factory=list)
    records: list[DiscoveredBusinessItem] = Field(default_factory=list)
    deep_counters: DeepExtractionCounters = Field(default_factory=DeepExtractionCounters)


class BusinessReviewItem(BaseModel):
    id: str
    review_id: str
    reviewer_name: str | None = None
    reviewer_profile_url: str | None = None
    reviewer_profile_id: str | None = None
    review_text: str | None = None
    star_rating: float | None = None
    published_at: datetime | None = None
    relative_time: str | None = None
    review_language: str | None = None
    reviewer_photos: list[str] = Field(default_factory=list)
    likes_count: int | None = None
    owner_response: str | None = None
    owner_response_date: datetime | None = None
    review_url: str | None = None
    page_number: int = 1


class BusinessServiceItem(BaseModel):
    id: str
    service_name: str
    service_description: str | None = None
    service_category: str = ""
    price_info: str | None = None
    service_url: str | None = None
    booking_info: str | None = None


class BusinessProductItem(BaseModel):
    id: str
    product_name: str
    product_description: str | None = None
    product_category: str = ""
    price_text: str | None = None
    currency: str | None = None
    image_url: str | None = None
    product_url: str | None = None
    is_menu_item: bool = False


class BusinessAttributeItem(BaseModel):
    id: str
    attribute_group: str
    attribute_key: str
    attribute_value: str


class BusinessMediaItem(BaseModel):
    id: str
    photo_id: str
    photo_url: str
    photo_category: str
    description: str | None = None
    source_name: str


class SectionCheckpointItem(BaseModel):
    section_name: str
    status: str
    available_records: int
    collected_records: int
    pages_processed: int
    failed_pages: int
    next_cursor_token: str | None = None
    retry_count: int
    last_error: str | None = None
    last_collected_at: datetime | None = None
    partial_reason: str | None = None


class FieldProvenanceItem(BaseModel):
    field_name: str
    source_key: str
    observation_id: str | None = None
    extraction_version: str
    confidence: float
    observed_at: datetime


class BusinessFullProfileResponse(BaseModel):
    id: str
    run_id: str
    country_code: str
    state_code: str
    state_name: str
    category_id: str
    category_name: str
    subcategory_id: str
    subcategory_name: str
    place_id: str
    cid: str | None = None
    ftid: str | None = None
    business_name: str
    primary_category: str | None = None
    additional_categories: list[str] = Field(default_factory=list)
    description: str | None = None
    business_type: str | None = None
    business_status: str | None = None
    establishment_info: str | None = None
    listing_url: str | None = None
    address: str | None = None
    street_address: str | None = None
    street_number: str | None = None
    street_name: str | None = None
    city: str | None = None
    county_district: str | None = None
    postal_code: str | None = None
    latitude: float | None = None
    longitude: float | None = None
    location_map_url: str | None = None
    plus_code: str | None = None
    branch_info: str | None = None
    phone: str | None = None
    additional_phones: list[str] = Field(default_factory=list)
    international_phone: str | None = None
    website: str | None = None
    appointment_url: str | None = None
    booking_url: str | None = None
    contact_url: str | None = None
    emails: list[str] = Field(default_factory=list)
    opening_hours: dict[str, Any] | None = None
    timezone: str | None = None
    is_open_now: bool | None = None
    temporarily_closed: bool | None = None
    permanently_closed: bool | None = None
    special_hours: list[dict[str, Any]] = Field(default_factory=list)
    holiday_hours: list[dict[str, Any]] = Field(default_factory=list)
    price_info: str | None = None
    rating: float | None = None
    review_count: int | None = None
    rating_distribution: dict[str, int] = Field(default_factory=dict)
    popular_times: dict[str, Any] | None = None
    live_busyness: dict[str, Any] | None = None
    questions_answers: list[dict[str, Any]] = Field(default_factory=list)
    highlights: list[str] = Field(default_factory=list)
    announcements: list[dict[str, Any]] = Field(default_factory=list)
    related_businesses: list[dict[str, Any]] = Field(default_factory=list)
    detail_extraction_status: str = "pending"
    completeness_percent: float = 0.0
    csv_export_status: str = "pending"
    csv_exported_sections: list[str] = Field(default_factory=list)
    section_statuses: dict[str, str] = Field(default_factory=dict)
    extraction_metrics: dict[str, Any] = Field(default_factory=dict)
    raw_observation_id: str
    detail_raw_observation_id: str | None = None
    collected_at: datetime
    extracted_at: datetime | None = None
    reviews: list[BusinessReviewItem] = Field(default_factory=list)
    services: list[BusinessServiceItem] = Field(default_factory=list)
    products: list[BusinessProductItem] = Field(default_factory=list)
    attributes: list[BusinessAttributeItem] = Field(default_factory=list)
    media: list[BusinessMediaItem] = Field(default_factory=list)
    section_checkpoints: list[SectionCheckpointItem] = Field(default_factory=list)
    provenance: list[FieldProvenanceItem] = Field(default_factory=list)


class StartGoogleMapsRunRequest(BaseModel):
    run_id: str | None = None
    country_sequence: list[str] = Field(default_factory=lambda: ["US", "MX"])
    state_codes_by_country: dict[str, list[str]] = Field(default_factory=dict)
    category_ids: list[str] = Field(default_factory=list)
    include_subcategories: bool = True
    max_businesses: int | None = Field(default=None, ge=1)
    mode: str = "search_rpc"
    taxonomy_version_id: str | None = None
    enable_playwright_fallback: bool = True
    write_csv: bool = True


class StartGoogleMapsRunResponse(BaseModel):
    run_id: str
    workflow_id: str
    task_queue: str
    status: str
    taxonomy_version_id: str | None = None
    message: str
