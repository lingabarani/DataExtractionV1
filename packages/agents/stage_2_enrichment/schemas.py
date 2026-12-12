"""Pydantic schemas and typed contracts for Stage 2 Company Enrichment and AI Intelligence."""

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


class WebsiteDiscoveryCandidate(BaseModel):
    """Candidate company domain discovered from Stage 1 payload or SearXNG search."""

    url: str
    domain: str
    discovery_method: Literal["raw_observation", "searxng", "fixture"]
    verified: bool = False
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
    leadership_cues: list[LeadershipCue] = Field(default_factory=list)
    business_contacts: list[BusinessContactCue] = Field(default_factory=list)

    @field_validator("sub_industries", "tech_stack_cues", mode="before")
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
    sub_industries: list[str] = Field(default_factory=list)
    taxonomy_code: str | None = None
    taxonomy_system: str | None = None
    tech_stack: list[str] = Field(default_factory=list)
    founded_year: int | None = None
    employee_range: str | None = None
    headquarters_city: str | None = None
    headquarters_state: str | None = None
    headquarters_country: str | None = None
    leadership_cues: list[LeadershipCue] = Field(default_factory=list)
    business_contacts: list[BusinessContactCue] = Field(default_factory=list)
    confidence_scores: dict[str, float] = Field(default_factory=dict)
    overall_confidence: float = Field(default=0.0, ge=0.0, le=1.0)


class EnrichmentResult(BaseModel):
    """Complete Stage 2 enrichment outcome linked back to its Stage 1 RawObservation."""

    observation_id: UUID
    crawl_evidence_id: UUID | None = None
    enriched_record_id: UUID | None = None
    source_key: str
    source_channel: str
    canonical_domain: str | None = None
    website_url: str | None = None
    website_verified: bool = False
    extraction_version: str
    llm_used: bool = False
    llm_model: str | None = None
    prompt_version: str | None = None
    evidence_uri: str | None = None
    profile: ExtractedCompanyProfile
