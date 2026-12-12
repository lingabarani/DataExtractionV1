"""Company search & profile serving endpoints (/api/v1/companies)."""

from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.orm import Session

from apps.api.app.dependencies import (
    TenantContext,
    get_app_settings,
    get_db_session,
    get_tenant_context,
)
from apps.api.app.schemas import CompanyProfileResponse, CompanySearchResponse
from packages.agents.stage_7_serving import (
    CompanySearchParams,
    PostgresSearchService,
    RedisSearchCache,
)
from packages.core.config import PlatformSettings

router = APIRouter()


@router.get("/search", response_model=CompanySearchResponse, summary="Search master companies")
def search_companies(
    session: Annotated[Session, Depends(get_db_session)],
    settings: Annotated[PlatformSettings, Depends(get_app_settings)],
    tenant: Annotated[TenantContext, Depends(get_tenant_context)],
    q: Annotated[str | None, Query(max_length=200)] = None,
    fuzzy: Annotated[bool, Query()] = True,
    country_code: Annotated[str | None, Query(max_length=8)] = None,
    state_code: Annotated[str | None, Query(max_length=32)] = None,
    city: Annotated[str | None, Query(max_length=120)] = None,
    taxonomy_code: Annotated[str | None, Query(max_length=32)] = None,
    min_quality_score: Annotated[float, Query(ge=0.0, le=1.0)] = 0.0,
    limit: Annotated[int, Query(ge=1, le=200)] = 20,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> CompanySearchResponse:
    """Execute PostgreSQL FTS + pg_trgm search scoped strictly by tenant visibility."""
    svc = PostgresSearchService(cache=RedisSearchCache(settings))
    result = svc.search_companies(
        session,
        CompanySearchParams(
            query=q,
            fuzzy=fuzzy,
            country_code=country_code,
            state_code=state_code,
            city=city,
            taxonomy_code=taxonomy_code,
            min_quality_score=min_quality_score,
            limit=limit,
            offset=offset,
        ),
        tenant_id=tenant.tenant_id,
    )
    return CompanySearchResponse(**result)


@router.get(
    "/{canonical_org_id}",
    response_model=CompanyProfileResponse,
    summary="Fetch full company profile with verified contacts and provenance",
)
def get_company_profile(
    canonical_org_id: str,
    session: Annotated[Session, Depends(get_db_session)],
    tenant: Annotated[TenantContext, Depends(get_tenant_context)],
) -> CompanyProfileResponse:
    svc = PostgresSearchService()
    profile = svc.get_company_profile(
        session,
        canonical_org_id=canonical_org_id,
        tenant_id=tenant.tenant_id,
    )
    if profile is None:
        raise HTTPException(status_code=404, detail="Company profile not found for tenant")
    return CompanyProfileResponse(**profile)
