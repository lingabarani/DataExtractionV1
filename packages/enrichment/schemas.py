"""Pydantic schemas and typed contracts for Stage 2 Company Enrichment and AI Intelligence.

Selectively ported from dev/roshan `packages/agents/stage_2_enrichment/schemas.py`
into DataExtraction's canonical `packages/enrichment/` package.
"""

from __future__ import annotations

from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field, field_validator


class LeadershipCue(BaseModel):
    """Publicly disclosed corporate officer or leadership role on a company website."""

    name: str
    role_title: str
    department: str | None = None
    source_url: str | None = None


class BusinessContactCue(BaseModel):
    """Authorized public business contact channel extracted from public company pages."""

    contact_type: Literal["email", "phone", "social"]
    value: str
    label: str | None = None
    source_url: str | None = None


class CertificationClaim(BaseModel):
    """Structured certification/regulatory claim with provenance and verification outcome."""

    name: str
    standard: str | None = None
    claim_type: Literal[
        "certification",
        "regulatory_registration",
        "authorization",
        "general_mention",
    ] = "general_mention"
    issuer: str | None = None
    certificate_number: str | None = None
    issue_date: str | None = None
    expiry_date: str | None = None
    scope: str | None = None
    company_name: str | None = None
    source_url: str | None = None
    supporting_urls: list[str] = Field(default_factory=list)
    source_page: str | None = None
    extraction_method: str = "html_deterministic"
    evidence_snippet: str | None = None
    verified: bool = False
    verification_status: Literal[
        "verified",
        "claimed",
        "unverified",
        "expired",
        "unable_to_verify",
    ] = "unverified"
    verification_source: str | None = None
    evidence_collected_at: str | None = None
    last_verified_at: str | None = None
    verification_reason: str | None = None

    @field_validator("verification_status", mode="before")
    @classmethod
    def _normalize_legacy_status(cls, value: object) -> str:
        if value == "unverified_claim":
            return "claimed"
        if value == "general_mention":
            return "unverified"
        return str(value or "unverified")


class WebsiteDiscoveryCandidate(BaseModel):
    """Candidate company domain discovered from Stage 1 payload or SearXNG search."""

    url: str
    domain: str
    discovery_method: Literal["raw_observation", "searxng", "fixture"]
    verified: bool = False
    accessible: bool = False
    identity_verified: bool = False
    identity_evidence: str | None = None
    http_status: int | None = None
    confidence: float = Field(default=0.0, ge=0.0, le=1.0)


class CrawledPageArtifact(BaseModel):
    """Sanitized evidence extracted from one crawled public corporate HTML page."""

    url: str
    final_url: str
    domain: str
    http_status: int
    content_type: str | None = None
    html: str = ""
    text_content: str = ""
    title: str | None = None
    meta_description: str | None = None
    internal_links: list[str] = Field(default_factory=list)
    script_sources: list[str] = Field(default_factory=list)
    headers: dict[str, str] = Field(default_factory=dict)
    raw_json_ld: list[dict[str, object]] = Field(default_factory=list)
    content_sha256: str
    robots_allowed: bool = True


class LLMCompanyExtractionPayload(BaseModel):
    """Strict Pydantic schema enforced on local Ollama structured JSON responses."""

    company_name: str | None = None
    summary: str | None = None
    primary_industry: str | None = None
    sub_industries: list[str] = Field(default_factory=list)
    founded_year: int | None = Field(default=None, ge=1750, le=2035)
    employee_range: str | None = None
    headquarters_city: str | None = None
    headquarters_state: str | None = None
    headquarters_country: str | None = None
    tech_stack_cues: list[str] = Field(default_factory=list)
    products: list[str] = Field(default_factory=list)
    services: list[str] = Field(default_factory=list)
    certifications: list[str] = Field(default_factory=list)
    partnerships: list[str] = Field(default_factory=list)
    registration_cues: list[str] = Field(default_factory=list)
    hiring_signals: list[str] = Field(default_factory=list)
    financial_cues: list[str] = Field(default_factory=list)
    leadership_cues: list[LeadershipCue] = Field(default_factory=list)
    business_contacts: list[BusinessContactCue] = Field(default_factory=list)

    @field_validator(
        "sub_industries",
        "tech_stack_cues",
        "products",
        "services",
        "certifications",
        "partnerships",
        "registration_cues",
        "hiring_signals",
        "financial_cues",
        mode="before",
    )
    @classmethod
    def _coerce_str_list(cls, value: object) -> list[str]:
        if not value:
            return []
        if isinstance(value, str):
            return [value.strip()] if value.strip() else []
        if isinstance(value, list):
            return [str(v).strip() for v in value if str(v).strip()]
        return []


class ExtractedCompanyProfile(BaseModel):
    """Normalized Stage 2 company intelligence profile with calibrated confidence scores."""

    company_name: str | None = None
    summary: str | None = None
    primary_industry: str | None = None
    stage1_category: str | None = None
    sub_industries: list[str] = Field(default_factory=list)
    taxonomy_code: str | None = None
    taxonomy_system: str | None = None
    naics_description: str | None = None
    classification_source: str | None = None
    classification_confidence: float = Field(default=0.0, ge=0.0, le=1.0)
    classification_status: Literal["verified", "provisional", "unclassified", "conflict"] = (
        "unclassified"
    )
    unmapped_reason: str | None = None
    industry_conflict: bool = False
    industry_conflict_reason: str | None = None
    tech_stack: list[str] = Field(default_factory=list)
    products: list[str] = Field(default_factory=list)
    services: list[str] = Field(default_factory=list)
    certifications: list[str] = Field(default_factory=list)
    certification_claims: list[CertificationClaim] = Field(default_factory=list)
    partnerships: list[str] = Field(default_factory=list)
    registration_cues: list[str] = Field(default_factory=list)
    news_highlights: list[dict[str, str]] = Field(default_factory=list)
    hiring_signals: list[str] = Field(default_factory=list)
    financial_cues: list[str] = Field(default_factory=list)
    third_party_urls: list[dict[str, str]] = Field(default_factory=list)
    field_extraction_methods: dict[str, str] = Field(default_factory=dict)
    founded_year: int | None = None
    employee_range: str | None = None
    headquarters_city: str | None = None
    headquarters_state: str | None = None
    headquarters_country: str | None = None
    leadership_cues: list[LeadershipCue] = Field(default_factory=list)
    business_contacts: list[BusinessContactCue] = Field(default_factory=list)
    confidence_scores: dict[str, float] = Field(default_factory=dict)
    overall_confidence: float = Field(default=0.0, ge=0.0, le=1.0)


QUERY_CATEGORIES: tuple[str, ...] = (
    "company_profile",
    "products",
    "services",
    "contact_details",
    "leadership",
    "locations",
    "industry",
    "technologies",
    "social_media",
    "registration",
    "certifications",
    "partnerships",
    "news",
    "recruitment",
    "financial_information",
)

QueryCategoryLiteral = Literal[
    "company_profile",
    "products",
    "services",
    "contact_details",
    "leadership",
    "locations",
    "industry",
    "technologies",
    "social_media",
    "registration",
    "certifications",
    "partnerships",
    "news",
    "recruitment",
    "financial_information",
]


class Stage2OrganizationInput(BaseModel):
    """Normalized Stage 1 organization record fed into Stage 2 query generation."""

    organization_id: str | UUID
    raw_observation_id: str | UUID | None = None
    company_name: str
    country: str
    state: str | None = None
    state_name: str | None = None
    city: str | None = None
    business_category: str | None = None
    category_id: str | None = None
    phone: str | None = None
    website: str | None = None
    verified_domain: str | None = None
    processing_status: str = "pending"


class GeneratedSearXNGQuery(BaseModel):
    """Structured SearXNG discovery query generated for an organization in Stage 2 Phase 1."""

    organization_id: str | UUID
    query_id: str
    query_category: QueryCategoryLiteral
    query_text: str
    priority: int = Field(ge=1, le=100)
    country: str
    language: Literal["en", "es"]
    execution_status: Literal["pending", "queued", "completed", "skipped", "failed"] = "pending"


def stage1_record_to_stage2_input(
    record: dict[str, object],
    *,
    default_country: str = "US",
) -> Stage2OrganizationInput:
    """
    Normalize any Stage 1 source record (Google Maps, OSM, US Federal, OpenDirs,
    Mexico DENUE/SIEM, or external MCP) into `Stage2OrganizationInput`.
    """
    from urllib.parse import urlparse

    org_id = (
        record.get("organization_id")
        or record.get("id")
        or record.get("external_id")
        or record.get("place_id")
        or record.get("clee")
        or record.get("cik")
        or record.get("lei")
        or "unknown-org"
    )
    name = (
        record.get("company_name")
        or record.get("name")
        or record.get("legal_name")
        or record.get("nom_estab")
        or record.get("raz_social")
        or ""
    )
    raw_country = str(
        record.get("country_code")
        or record.get("country")
        or default_country
    ).strip().upper()
    if raw_country in {"UNITED STATES", "USA", "US"}:
        country = "US"
    elif raw_country in {"MEXICO", "MÉXICO", "MX"}:
        country = "MX"
    else:
        country = raw_country[:2] or default_country

    website = record.get("website") or record.get("www")
    verified_domain = record.get("verified_domain") or record.get("domain")
    if not verified_domain and isinstance(website, str) and website.strip():
        candidate = website.strip()
        if not candidate.startswith(("http://", "https://")):
            candidate = "https://" + candidate
        host = (urlparse(candidate).hostname or "").lower().removeprefix("www.")
        if "." in host:
            verified_domain = host

    category = (
        record.get("business_category")
        or record.get("primary_category")
        or record.get("category")
        or record.get("industry")
        or record.get("nombre_act")
        or record.get("scian_description")
    )

    return Stage2OrganizationInput(
        organization_id=str(org_id),
        raw_observation_id=str(record["raw_observation_id"]) if record.get("raw_observation_id") else None,
        company_name=str(name).strip() or str(org_id),
        country=country,
        state=str(record.get("state_code") or record.get("state") or "") or None,
        state_name=str(record.get("state_name") or record.get("entidad") or "") or None,
        city=str(record.get("city") or record.get("municipio") or "") or None,
        business_category=str(category).strip() if category else None,
        category_id=str(record.get("category_id") or record.get("codigo_act") or record.get("naics_code") or "") or None,
        phone=str(record.get("phone") or record.get("telefono") or "") or None,
        website=str(website).strip() if website else None,
        verified_domain=str(verified_domain).strip().lower() if verified_domain else None,
        processing_status=str(record.get("processing_status") or "pending"),
    )
