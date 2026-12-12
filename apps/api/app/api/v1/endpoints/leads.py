"""Tenant-isolated lead management endpoints (/api/v1/leads)."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session

from apps.api.app.dependencies import TenantContext, get_db_session, get_tenant_context
from apps.api.app.schemas import (
    AddLeadItemRequest,
    CreateLeadListRequest,
    LeadItemResponse,
    LeadListDetailResponse,
    LeadListResponse,
)
from packages.agents.stage_7_serving import LeadAndExportService
from packages.database.repositories import ServingProjectionRepository

router = APIRouter()


@router.post("/lists", response_model=LeadListResponse, summary="Create or reuse a lead list")
def create_lead_list(
    payload: CreateLeadListRequest,
    session: Annotated[Session, Depends(get_db_session)],
    tenant: Annotated[TenantContext, Depends(get_tenant_context)],
) -> LeadListResponse:
    row = ServingProjectionRepository(session).create_lead_list(
        tenant_id=tenant.tenant_id,
        name=payload.name.strip(),
        description=payload.description,
        created_by=tenant.actor,
    )
    session.commit()
    return LeadListResponse(
        id=str(row.id),
        tenant_id=row.tenant_id,
        name=row.name,
        description=row.description,
        created_by=row.created_by,
        created_at=row.created_at,
    )


@router.get("/lists", response_model=list[LeadListResponse], summary="List tenant lead lists")
def list_lead_lists(
    session: Annotated[Session, Depends(get_db_session)],
    tenant: Annotated[TenantContext, Depends(get_tenant_context)],
) -> list[LeadListResponse]:
    rows = ServingProjectionRepository(session).list_lead_lists_for_tenant(tenant.tenant_id)
    return [
        LeadListResponse(
            id=str(r.id),
            tenant_id=r.tenant_id,
            name=r.name,
            description=r.description,
            created_by=r.created_by,
            created_at=r.created_at,
        )
        for r in rows
    ]


@router.get(
    "/lists/{list_id}",
    response_model=LeadListDetailResponse,
    summary="Fetch tenant lead list and saved items",
)
def get_lead_list(
    list_id: UUID,
    session: Annotated[Session, Depends(get_db_session)],
    tenant: Annotated[TenantContext, Depends(get_tenant_context)],
) -> LeadListDetailResponse:
    repo = ServingProjectionRepository(session)
    lead_list = repo.get_lead_list_for_tenant(list_id, tenant_id=tenant.tenant_id)
    if lead_list is None:
        raise HTTPException(status_code=404, detail="Lead list not found for tenant")
    items = repo.list_lead_items(lead_list.id, tenant_id=tenant.tenant_id)
    return LeadListDetailResponse(
        id=str(lead_list.id),
        tenant_id=lead_list.tenant_id,
        name=lead_list.name,
        description=lead_list.description,
        created_by=lead_list.created_by,
        created_at=lead_list.created_at,
        items=[
            LeadItemResponse(
                id=str(i.id),
                lead_list_id=str(i.lead_list_id),
                canonical_org_id=i.canonical_org_id,
                company_name=i.company_name,
                lead_status=i.lead_status,
                notes=i.notes,
            )
            for i in items
        ],
    )


@router.post(
    "/lists/{list_id}/items",
    response_model=LeadItemResponse,
    summary="Add a company to a tenant lead list",
)
def add_lead_item(
    list_id: UUID,
    payload: AddLeadItemRequest,
    session: Annotated[Session, Depends(get_db_session)],
    tenant: Annotated[TenantContext, Depends(get_tenant_context)],
) -> LeadItemResponse:
    res = LeadAndExportService().add_company_to_lead_list(
        session,
        tenant_id=tenant.tenant_id,
        list_id=list_id,
        canonical_org_id=payload.canonical_org_id,
        lead_status=payload.lead_status,
        notes=payload.notes,
    )
    session.commit()
    return LeadItemResponse(**res)
