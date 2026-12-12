"""AI Chat & Live Query assistant endpoints grounded in PostgreSQL (/api/v1/assistant)."""

from typing import Annotated

from fastapi import APIRouter, Depends
from sqlalchemy.orm import Session

from apps.api.app.dependencies import (
    TenantContext,
    get_app_settings,
    get_db_session,
    get_tenant_context,
)
from apps.api.app.schemas import AIChatResponse, AssistantQueryRequest, LiveQueryResponse
from packages.agents.stage_7_serving import (
    AIChatAndLiveQueryService,
    PostgresSearchService,
    RedisSearchCache,
)
from packages.core.config import PlatformSettings
from packages.integrations.llm import OllamaClient

router = APIRouter()


@router.post("/live-query", response_model=LiveQueryResponse, summary="Natural-language Live Query")
async def run_live_query(
    payload: AssistantQueryRequest,
    session: Annotated[Session, Depends(get_db_session)],
    settings: Annotated[PlatformSettings, Depends(get_app_settings)],
    tenant: Annotated[TenantContext, Depends(get_tenant_context)],
) -> LiveQueryResponse:
    svc = AIChatAndLiveQueryService(
        search_service=PostgresSearchService(cache=RedisSearchCache(settings)),
        ollama_client=OllamaClient(settings) if settings.ollama_enabled else None,
    )
    result = await svc.execute_live_query(
        session,
        question=payload.question,
        tenant_id=tenant.tenant_id,
        limit=payload.limit,
    )
    return LiveQueryResponse(**result)


@router.post("/chat", response_model=AIChatResponse, summary="Grounded B2B AI Chat")
async def run_ai_chat(
    payload: AssistantQueryRequest,
    session: Annotated[Session, Depends(get_db_session)],
    settings: Annotated[PlatformSettings, Depends(get_app_settings)],
    tenant: Annotated[TenantContext, Depends(get_tenant_context)],
) -> AIChatResponse:
    svc = AIChatAndLiveQueryService(
        search_service=PostgresSearchService(cache=RedisSearchCache(settings)),
        ollama_client=OllamaClient(settings) if settings.ollama_enabled else None,
    )
    result = await svc.chat(
        session,
        question=payload.question,
        tenant_id=tenant.tenant_id,
        limit=payload.limit,
    )
    return AIChatResponse(**result)
