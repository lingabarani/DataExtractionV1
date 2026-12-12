"""Verified non-suppressed business contact search endpoints (/api/v1/contacts)."""

from typing import Annotated

from fastapi import APIRouter, Depends, Query
from sqlalchemy.orm import Session

from apps.api.app.dependencies import TenantContext, get_db_session, get_tenant_context
from apps.api.app.schemas import ContactSearchResponse
from packages.agents.stage_7_serving import ContactSearchParams, PostgresSearchService

router = APIRouter()


@router.get("/search", response_model=ContactSearchResponse, summary="Search verified contacts")
def search_contacts(
    session: Annotated[Session, Depends(get_db_session)],
    tenant: Annotated[TenantContext, Depends(get_tenant_context)],
    q: Annotated[str | None, Query(max_length=200)] = None,
    canonical_org_id: Annotated[str | None, Query(max_length=64)] = None,
    department: Annotated[str | None, Query(max_length=64)] = None,
    contact_type: Annotated[str | None, Query(max_length=32)] = None,
    country_code: Annotated[str | None, Query(max_length=8)] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 25,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> ContactSearchResponse:
    """Search non-suppressed verified contacts visible to the authenticated tenant."""
    result = PostgresSearchService().search_contacts(
        session,
        ContactSearchParams(
            query=q,
            canonical_org_id=canonical_org_id,
            department=department,
            contact_type=contact_type,
            country_code=country_code,
            limit=limit,
            offset=offset,
        ),
        tenant_id=tenant.tenant_id,
    )
    return ContactSearchResponse(**result)
