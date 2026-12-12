"""Pydantic request and response schemas for Stage 7 Serving, AI Chat, Leads & Admin APIs."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class CompanySearchItem(BaseModel):
    canonical_org_uuid: str
    canonical_org_id: str
    canonical_name: str
    primary_domain: str | None = None
    normalized_phone: str | None = None
    country_code: str | None = None
    state_code: str | None = None
    city: str | None = None
    postal_code: str | None = None
    primary_industry: str | None = None
    taxonomy_code: str | None = None
    quality_score: float
    approved_contacts_count: int
    publication_version: str
    tenant_id: str | None = None
    relevance_score: float = 0.0


class CompanySearchResponse(BaseModel):
    total: int
    limit: int
    offset: int
    search_backend: str
    cache_hit: bool
    items: list[CompanySearchItem]


class ContactProfileItem(BaseModel):
    contact_id: str
    canonical_org_id: str | None = None
    company_name: str | None = None
    contact_type: str
    full_name: str | None = None
    normalized_role: str | None = None
    department: str | None = None
    seniority_level: str | None = None
    is_role_based: bool = False
    contact_value: str
    country_code: str | None = None
    validation_status: str
    confidence_score: float


class CompanyProfileResponse(BaseModel):
    canonical_org_uuid: str
    canonical_org_id: str
    canonical_name: str
    primary_domain: str | None = None
    normalized_phone: str | None = None
    country_code: str | None = None
    state_code: str | None = None
    city: str | None = None
    postal_code: str | None = None
    primary_industry: str | None = None
    taxonomy_code: str | None = None
    quality_score: float
    approved_contacts_count: int
    publication_version: str
    tenant_id: str | None = None
    contacts: list[ContactProfileItem] = Field(default_factory=list)
    validation: dict[str, Any] | None = None
    sources: list[str] = Field(default_factory=list)
    field_provenance_count: int = 0


class ContactSearchResponse(BaseModel):
    total: int
    limit: int
    offset: int
    items: list[ContactProfileItem]


class CreateLeadListRequest(BaseModel):
    name: str = Field(min_length=1, max_length=160)
    description: str | None = Field(default=None, max_length=500)


class LeadListResponse(BaseModel):
    id: str
    tenant_id: str
    name: str
    description: str | None = None
    created_by: str
    created_at: datetime


class AddLeadItemRequest(BaseModel):
    canonical_org_id: str = Field(min_length=1, max_length=64)
    lead_status: str = Field(default="new", pattern="^(new|qualified|contacted|disqualified)$")
    notes: str | None = Field(default=None, max_length=1000)


class LeadItemResponse(BaseModel):
    id: str
    lead_list_id: str
    canonical_org_id: str
    company_name: str
    lead_status: str
    notes: str | None = None


class LeadListDetailResponse(LeadListResponse):
    items: list[LeadItemResponse] = Field(default_factory=list)


class CreateExportRequest(BaseModel):
    export_format: str = Field(default="csv", pattern="^(csv|json|parquet)$")
    query: str | None = Field(default=None, max_length=200)
    country_code: str | None = Field(default=None, max_length=8)
    state_code: str | None = Field(default=None, max_length=32)
    min_quality_score: float = Field(default=0.0, ge=0.0, le=1.0)
    limit: int = Field(default=200, ge=1, le=500)


class ExportJobResponse(BaseModel):
    id: str
    tenant_id: str
    export_format: str
    status: str
    row_count: int
    sha256: str
    created_at: datetime


class AssistantQueryRequest(BaseModel):
    question: str = Field(min_length=2, max_length=1000)
    limit: int = Field(default=10, ge=1, le=50)


class LiveQueryResponse(BaseModel):
    question: str
    llm_planned: bool
    query_plan: dict[str, Any]
    total: int
    search_backend: str
    items: list[CompanySearchItem]


class AIChatResponse(BaseModel):
    question: str
    answer: str
    cited_canonical_org_ids: list[str]
    llm_used: bool
    query_plan: dict[str, Any]
    total_matches: int
    records: list[CompanySearchItem]


class ProjectionSyncResponse(BaseModel):
    run_id: str
    companies_projected: int
    contacts_projected: int
    suppressed_contacts_purged: int
    outbox_events_dispatched: int
    cache_version: int


class SuppressionCreateRequest(BaseModel):
    identifier: str = Field(min_length=3, max_length=320)
    identifier_type: str = Field(pattern="^(email|phone|domain)$")
    reason: str = Field(min_length=2, max_length=120)


class SuppressionApplyResponse(BaseModel):
    status: str
    identifier_type: str
    impacted_contacts: int


class FreshnessMonitorItem(BaseModel):
    canonical_org_id: str
    staleness_status: str
    refresh_interval_days: int
    recheck_count: int
    last_checked_at: datetime
    next_recheck_at: datetime


class ChangeEventItem(BaseModel):
    id: str
    canonical_org_id: str
    change_type: str
    severity: str
    changed_fields: list[dict[str, Any]]
    revalidation_triggered: bool
    republished_version: str | None = None
    detected_at: datetime


class FreshnessOverviewResponse(BaseModel):
    monitors: list[FreshnessMonitorItem]
    recent_changes: list[ChangeEventItem]
    quarantine_count: int
    approved_validation_count: int
