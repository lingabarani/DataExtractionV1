"""Admin operations endpoints: projection sync, suppression opt-outs & freshness ops."""

import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from apps.api.app.dependencies import (
    TenantContext,
    get_app_settings,
    get_db_session,
    get_tenant_context,
)
from apps.api.app.schemas import (
    ChangeEventItem,
    FreshnessMonitorItem,
    FreshnessOverviewResponse,
    ProjectionSyncResponse,
    SuppressionApplyResponse,
    SuppressionCreateRequest,
)
from packages.agents.stage_4_contacts import PrivacyPolicyEngine
from packages.agents.stage_7_serving import RedisSearchCache, Stage7ProjectionService
from packages.core.config import PlatformSettings
from packages.database.models import (
    FreshnessMonitorPolicy,
    QuarantineRecord,
    ValidationResult,
)
from packages.database.repositories import FreshnessRepository
from packages.services.freshness import ContinuousFreshnessService

router = APIRouter()


def _enforce_admin_if_prod(settings: PlatformSettings, tenant: TenantContext) -> None:
    if settings.environment in {"staging", "production"} and not tenant.is_admin:
        raise HTTPException(status_code=403, detail="Admin privilege required")


@router.post(
    "/projections/sync",
    response_model=ProjectionSyncResponse,
    summary="Trigger Stage 7 PostgreSQL projection synchronization",
)
def sync_search_projections(
    session: Annotated[Session, Depends(get_db_session)],
    settings: Annotated[PlatformSettings, Depends(get_app_settings)],
    tenant: Annotated[TenantContext, Depends(get_tenant_context)],
) -> ProjectionSyncResponse:
    _enforce_admin_if_prod(settings, tenant)
    summary = Stage7ProjectionService(cache=RedisSearchCache(settings)).project_from_master(
        session,
        run_id=f"admin-sync-{uuid.uuid4().hex[:8]}",
    )
    session.commit()
    return ProjectionSyncResponse(
        run_id=summary.run_id,
        companies_projected=summary.companies_projected,
        contacts_projected=summary.contacts_projected,
        suppressed_contacts_purged=summary.suppressed_contacts_purged,
        outbox_events_dispatched=summary.outbox_events_dispatched,
        cache_version=summary.cache_version,
    )


@router.post(
    "/suppressions",
    response_model=SuppressionApplyResponse,
    summary="Register privacy suppression opt-out and purge projected contacts",
)
def register_suppression(
    payload: SuppressionCreateRequest,
    session: Annotated[Session, Depends(get_db_session)],
    settings: Annotated[PlatformSettings, Depends(get_app_settings)],
    tenant: Annotated[TenantContext, Depends(get_tenant_context)],
) -> SuppressionApplyResponse:
    _enforce_admin_if_prod(settings, tenant)
    impacted = PrivacyPolicyEngine().register_and_apply_suppression(
        session,
        identifier=payload.identifier,
        identifier_type=payload.identifier_type,
        reason=payload.reason,
        tenant_id=tenant.tenant_id,
        actor=tenant.actor,
    )
    Stage7ProjectionService(cache=RedisSearchCache(settings)).project_from_master(
        session,
        run_id=f"suppression-sync-{uuid.uuid4().hex[:8]}",
    )
    session.commit()
    return SuppressionApplyResponse(
        status="suppressed",
        identifier_type=payload.identifier_type,
        impacted_contacts=impacted,
    )


@router.get(
    "/freshness",
    response_model=FreshnessOverviewResponse,
    summary="Inspect continuous freshness monitors, change events, and quarantine counts",
)
def get_freshness_overview(
    session: Annotated[Session, Depends(get_db_session)],
    settings: Annotated[PlatformSettings, Depends(get_app_settings)],
    tenant: Annotated[TenantContext, Depends(get_tenant_context)],
) -> FreshnessOverviewResponse:
    _enforce_admin_if_prod(settings, tenant)
    monitors = list(
        session.scalars(
            select(FreshnessMonitorPolicy)
            .order_by(FreshnessMonitorPolicy.next_recheck_at.asc())
            .limit(50)
        ).all()
    )
    changes = FreshnessRepository(session).list_recent_changes(limit=50)
    quarantine_count = int(
        session.scalar(
            select(func.count())
            .select_from(QuarantineRecord)
            .where(QuarantineRecord.status == "quarantined")
        )
        or 0
    )
    approved_count = int(
        session.scalar(
            select(func.count())
            .select_from(ValidationResult)
            .where(ValidationResult.approved_for_publication.is_(True))
        )
        or 0
    )
    return FreshnessOverviewResponse(
        monitors=[
            FreshnessMonitorItem(
                canonical_org_id=m.canonical_org_id,
                staleness_status=m.staleness_status,
                refresh_interval_days=m.refresh_interval_days,
                recheck_count=m.recheck_count,
                last_checked_at=m.last_checked_at,
                next_recheck_at=m.next_recheck_at,
            )
            for m in monitors
        ],
        recent_changes=[
            ChangeEventItem(
                id=str(c.id),
                canonical_org_id=c.canonical_org_id,
                change_type=c.change_type,
                severity=c.severity,
                changed_fields=list(c.changed_fields_json),
                revalidation_triggered=c.revalidation_triggered,
                republished_version=c.republished_version,
                detected_at=c.detected_at,
            )
            for c in changes
        ],
        quarantine_count=quarantine_count,
        approved_validation_count=approved_count,
    )


@router.post(
    "/freshness/scan",
    summary="Execute continuous freshness & change detection scan",
)
def trigger_freshness_scan(
    session: Annotated[Session, Depends(get_db_session)],
    settings: Annotated[PlatformSettings, Depends(get_app_settings)],
    tenant: Annotated[TenantContext, Depends(get_tenant_context)],
) -> dict[str, object]:
    _enforce_admin_if_prod(settings, tenant)
    summary = ContinuousFreshnessService(
        projection_service=Stage7ProjectionService(cache=RedisSearchCache(settings))
    ).scan_and_reconcile_changes(
        session,
        run_id=f"fresh-scan-{uuid.uuid4().hex[:8]}",
        trigger_controlled_republication=False,
    )
    session.commit()
    return {
        "run_id": summary.run_id,
        "monitors_evaluated": summary.monitors_evaluated,
        "due_or_stale_count": summary.due_or_stale_count,
        "changes_detected_count": summary.changes_detected_count,
        "revalidated_approved_count": summary.revalidated_approved_count,
        "republished_version": summary.republished_version,
    }
