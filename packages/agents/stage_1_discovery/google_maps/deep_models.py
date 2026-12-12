"""Typed Pydantic models and completeness helpers for deep Google Maps Stage 1 extraction."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field

SectionStatus = Literal[
    "pending",
    "running",
    "completed",
    "partial",
    "not_available",
    "failed",
    "blocked",
    "limit_reached",
]

ALL_EXTRACTION_SECTIONS: tuple[str, ...] = (
    "business_details",
    "contact_information",
    "operating_hours",
    "rating_summary",
    "reviews",
    "services",
    "products",
    "attributes",
    "photos",
    "questions_answers",
)

VALID_PHOTO_CATEGORIES: frozenset[str] = frozenset(
    {"exterior", "interior", "service", "product", "team", "customer", "other"}
)


class ExtractedReviewItem(BaseModel):
    """Single customer review extracted from Google Maps with optional owner response."""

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


class ReviewsPageResult(BaseModel):
    """One paginated batch of customer reviews."""

    place_id: str
    page_number: int = 1
    reviews: list[ExtractedReviewItem] = Field(default_factory=list)
    next_page_token: str | None = None
    total_available_reviews: int | None = None
    raw_payload: dict[str, Any] = Field(default_factory=dict)


class ExtractedServiceItem(BaseModel):
    """Structured service entry offered by a business."""

    service_name: str
    service_description: str | None = None
    service_category: str | None = None
    price_info: str | None = None
    service_url: str | None = None
    booking_info: str | None = None


class ExtractedProductItem(BaseModel):
    """Structured product or menu item listed on Google Maps."""

    product_name: str
    product_description: str | None = None
    product_category: str | None = None
    price_text: str | None = None
    currency: str | None = None
    image_url: str | None = None
    product_url: str | None = None
    is_menu_item: bool = False


class ExtractedAttributeItem(BaseModel):
    """Flexible key-value business attribute or facility metadata."""

    attribute_group: str = "general"
    attribute_key: str
    attribute_value: str


class ExtractedMediaItem(BaseModel):
    """Photo or media asset metadata indexed for a business."""

    photo_id: str
    photo_url: str
    photo_category: Literal[
        "exterior", "interior", "service", "product", "team", "customer", "other"
    ] = "other"
    description: str | None = None
    source_name: str = "google_maps_places"


class BusinessDetailExtraction(BaseModel):
    """Normalized deep profile payload extracted for a single discovered Google Maps business."""

    place_id: str
    cid: str | None = None
    ftid: str | None = None
    business_name: str | None = None
    primary_category: str | None = None
    additional_categories: list[str] = Field(default_factory=list)
    description: str | None = None
    business_type: str | None = None
    business_status: str | None = None
    establishment_info: str | None = None
    listing_url: str | None = None

    # Complete address & location
    address: str | None = None
    street_address: str | None = None
    street_number: str | None = None
    street_name: str | None = None
    city: str | None = None
    county_district: str | None = None
    state: str | None = None
    postal_code: str | None = None
    country: str | None = None
    latitude: float | None = None
    longitude: float | None = None
    location_map_url: str | None = None
    plus_code: str | None = None
    branch_info: str | None = None

    # Contact information (never fabricate emails)
    phone: str | None = None
    additional_phones: list[str] = Field(default_factory=list)
    international_phone: str | None = None
    website: str | None = None
    appointment_url: str | None = None
    booking_url: str | None = None
    contact_url: str | None = None
    emails: list[str] = Field(default_factory=list)

    # Operating hours
    opening_hours: dict[str, Any] | None = None
    timezone: str | None = None
    is_open_now: bool | None = None
    temporarily_closed: bool | None = None
    permanently_closed: bool | None = None
    special_hours: list[dict[str, Any]] = Field(default_factory=list)
    holiday_hours: list[dict[str, Any]] = Field(default_factory=list)
    price_info: str | None = None

    # Ratings & summary
    rating: float | None = None
    review_count: int | None = None
    rating_distribution: dict[str, int] = Field(default_factory=dict)

    # Services, products, attributes, media & extras
    services: list[ExtractedServiceItem] = Field(default_factory=list)
    products: list[ExtractedProductItem] = Field(default_factory=list)
    attributes: list[ExtractedAttributeItem] = Field(default_factory=list)
    media: list[ExtractedMediaItem] = Field(default_factory=list)
    popular_times: dict[str, Any] | None = None
    live_busyness: dict[str, Any] | None = None
    questions_answers: list[dict[str, Any]] = Field(default_factory=list)
    highlights: list[str] = Field(default_factory=list)
    announcements: list[dict[str, Any]] = Field(default_factory=list)
    related_businesses: list[dict[str, Any]] = Field(default_factory=list)

    # Per-section status and raw provenance
    section_statuses: dict[str, str] = Field(default_factory=dict)
    raw_payload: dict[str, Any] = Field(default_factory=dict)
    parser_version: str = "gmaps_detail_v1"
    unavailable_fields: list[str] = Field(default_factory=list)


def compute_completeness_percent(section_statuses: dict[str, str]) -> float:
    """Compute transparent 0..100 completeness score across all 10 extraction sections.

    ``completed`` contributes 1.0 and ``partial`` contributes 0.5;
    ``pending``, ``running``, ``not_available``, ``failed``, ``blocked``, and ``limit_reached`` contribute 0.0
    so incomplete or unavailable sections never falsely report 100% completeness.
    """
    if not ALL_EXTRACTION_SECTIONS:
        return 0.0
    score = 0.0
    for sec in ALL_EXTRACTION_SECTIONS:
        st = section_statuses.get(sec, "pending")
        if st == "completed":
            score += 1.0
        elif st == "partial":
            score += 0.5
    return round((score / len(ALL_EXTRACTION_SECTIONS)) * 100.0, 2)


def derive_overall_detail_status(section_statuses: dict[str, str]) -> str:
    """Summarize per-section extraction statuses into a single business detail status."""
    values = [section_statuses.get(sec, "pending") for sec in ALL_EXTRACTION_SECTIONS]
    if any(v == "blocked" for v in values):
        return "blocked"
    if all(v == "pending" for v in values):
        return "pending"
    if any(v == "running" for v in values):
        return "running"
    if all(v in {"failed", "not_available"} for v in values) and "failed" in values:
        return "failed"
    if all(v == "not_available" for v in values):
        return "not_available"
    completed_count = sum(1 for v in values if v == "completed")
    if (
        completed_count >= 4
        and not any(v in {"pending", "running", "partial", "failed", "limit_reached"} for v in values)
    ):
        return "completed"
    return "partial"
