"""Tenant-isolated CSV/JSON/Parquet dataset export endpoints (/api/v1/exports)."""

from pathlib import Path
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import FileResponse
from sqlalchemy.orm import Session

from apps.api.app.dependencies import TenantContext, get_db_session, get_tenant_context
from apps.api.app.schemas import CreateExportRequest, ExportJobResponse
from packages.agents.stage_7_serving import CompanySearchParams, LeadAndExportService
from packages.database.repositories import ServingProjectionRepository

router = APIRouter()

_MEDIA_TYPES: dict[str, str] = {
    "csv": "text/csv; charset=utf-8",
    "json": "application/json",
    "parquet": "application/vnd.apache.parquet",
}


@router.post("", response_model=ExportJobResponse, summary="Generate a tenant-scoped dataset export")
def create_export(
    payload: CreateExportRequest,
    session: Annotated[Session, Depends(get_db_session)],
    tenant: Annotated[TenantContext, Depends(get_tenant_context)],
) -> ExportJobResponse:
    res = LeadAndExportService().create_export(
        session,
        tenant_id=tenant.tenant_id,
        export_format=payload.export_format,
        search_params=CompanySearchParams(
            query=payload.query,
            country_code=payload.country_code,
            state_code=payload.state_code,
            min_quality_score=payload.min_quality_score,
            limit=payload.limit,
        ),
    )
    session.commit()
    return ExportJobResponse(
        id=str(res.job.id),
        tenant_id=res.job.tenant_id,
        export_format=res.job.export_format,
        status=res.job.status,
        row_count=res.job.row_count,
        sha256=res.job.sha256,
        created_at=res.job.created_at,
    )


@router.get("/{export_id}/download", summary="Download tenant-owned export artifact")
def download_export(
    export_id: UUID,
    session: Annotated[Session, Depends(get_db_session)],
    tenant: Annotated[TenantContext, Depends(get_tenant_context)],
) -> FileResponse:
    job = ServingProjectionRepository(session).get_export_for_tenant(
        export_id, tenant_id=tenant.tenant_id
    )
    if job is None:
        raise HTTPException(status_code=404, detail="Export not found for tenant")
    target = Path(job.file_path)
    if not target.is_file():
        raise HTTPException(status_code=404, detail="Export file no longer available")
    return FileResponse(
        path=target,
        media_type=_MEDIA_TYPES.get(job.export_format, "application/octet-stream"),
        filename=target.name,
    )
