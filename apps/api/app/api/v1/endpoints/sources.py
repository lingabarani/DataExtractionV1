"""Versioned source registry endpoints (/api/v1/sources)."""

from typing import Annotated

from fastapi import APIRouter, Depends, Query
from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, selectinload

from apps.api.app.dependencies import get_db_session
from apps.api.app.schemas import SourcesListResponse, SourceSummaryItem
from packages.core.exceptions import DatabaseError
from packages.core.logging import redact_text
from packages.database.models import SourceDefinition

router = APIRouter()


@router.get("", response_model=SourcesListResponse, summary="List registered discovery sources")
def list_sources(
    session: Annotated[Session, Depends(get_db_session)],
    channel: Annotated[str | None, Query(max_length=50)] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> SourcesListResponse:
    """List registered sources and current policy approval flags without leaking secrets."""
    try:
        count_stmt = select(func.count()).select_from(SourceDefinition)
        list_stmt = (
            select(SourceDefinition)
            .options(selectinload(SourceDefinition.policies))
            .order_by(SourceDefinition.source_key.asc())
            .offset(offset)
            .limit(limit)
        )
        if channel is not None:
            count_stmt = count_stmt.where(SourceDefinition.channel == channel)
            list_stmt = list_stmt.where(SourceDefinition.channel == channel)

        total = int(session.scalar(count_stmt) or 0)
        rows = list(session.scalars(list_stmt).all())
    except SQLAlchemyError as exc:
        raise DatabaseError(
            f"Unable to query source registry: {redact_text(str(exc))}",
            retryable=True,
        ) from exc

    items: list[SourceSummaryItem] = []
    for src in rows:
        latest_policy = src.policies[0] if src.policies else None
        items.append(
            SourceSummaryItem(
                source_key=src.source_key,
                display_name=src.display_name,
                channel=src.channel,
                country_scope=list(src.country_scope),
                auth_mode=src.auth_mode,
                rate_limit_rps=src.rate_limit_rps,
                license_name=src.license_name,
                enabled=src.enabled,
                policy_approved=bool(latest_policy and latest_policy.approved),
                allow_live_collection=bool(latest_policy and latest_policy.allow_live_collection),
            )
        )

    return SourcesListResponse(total=total, limit=limit, offset=offset, items=items)
