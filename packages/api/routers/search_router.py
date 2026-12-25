"""Tenant-scoped PostgreSQL full-text search; no legacy or mock fallback."""
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Response

from packages.api.dependencies import UserPrincipal, get_current_user
from packages.core.exceptions import SearchUnavailableError
from packages.core.logging import get_structured_logger
from packages.database.repositories.search import SearchFilters, SearchRepository
from packages.infrastructure.config_manager import config_manager
from packages.infrastructure.db_connector import get_connection, release_connection
from packages.services.search import SearchService

router = APIRouter(prefix="/api/search", tags=["Search"])
logger = get_structured_logger("api.search")
ENGINE = "postgresql_fts_pg_trgm"


def get_search_service() -> SearchService:
    return SearchService(SearchRepository(get_connection, release_connection, config_manager.get_search_policy()))


def _raise_unavailable(exc: SearchUnavailableError) -> None:
    logger.error("Published search unavailable", extra={"error_code": exc.code}, exc_info=True)
    raise HTTPException(status_code=503, detail=exc.public_detail()) from None


@router.get("/organizations")
def search_organizations(
    response: Response,
    q: str | None = Query(None, max_length=200),
    ein: str | None = Query(None, max_length=32),
    domain: str | None = Query(None, max_length=255),
    state: str | None = Query(None, max_length=32),
    intent_strength: str | None = Query(None, max_length=20),
    tech_category: str | None = Query(None, max_length=100),
    primary_crm: str | None = Query(None, max_length=100),
    primary_cloud: str | None = Query(None, max_length=100),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    current_user: UserPrincipal = Depends(get_current_user),
    service: SearchService = Depends(get_search_service),
) -> dict[str, Any]:
    filters = SearchFilters(q, ein, domain, state, intent_strength, tech_category,
                            primary_crm, primary_cloud, limit, offset)
    try:
        results = service.search(current_user.workspace_id, filters)
    except SearchUnavailableError as exc:
        _raise_unavailable(exc)
    except ValueError:
        raise HTTPException(status_code=422, detail="Invalid search scope or pagination") from None
    response.headers["X-Search-Engine"] = ENGINE
    return {"total": len(results), "limit": limit, "offset": offset, "search_engine": ENGINE, "results": results}


@router.get("/autocomplete")
def autocomplete_organizations(
    response: Response,
    prefix: str | None = Query(None, max_length=200),
    q: str | None = Query(None, max_length=200),
    query: str | None = Query(None, max_length=200),
    limit: int = Query(10, ge=1, le=25),
    current_user: UserPrincipal = Depends(get_current_user),
    service: SearchService = Depends(get_search_service),
) -> dict[str, Any]:
    search_prefix = (prefix or q or query or "").strip()
    if not search_prefix:
        return {"prefix": "", "source": ENGINE, "suggestions": []}
    try:
        suggestions = service.autocomplete(current_user.workspace_id, search_prefix, limit)
    except SearchUnavailableError as exc:
        _raise_unavailable(exc)
    response.headers["X-Search-Engine"] = ENGINE
    return {"prefix": search_prefix, "source": ENGINE, "suggestions": suggestions}


@router.get("/health")
def get_search_health(
    current_user: UserPrincipal = Depends(get_current_user),
    service: SearchService = Depends(get_search_service),
) -> dict[str, Any]:
    try:
        count = service.health(current_user.workspace_id)
    except SearchUnavailableError as exc:
        _raise_unavailable(exc)
    return {"engine": ENGINE, "status": "healthy", "projection_ready": True, "projected_entities": count}
