"""Aggregated /api/v1 FastAPI router."""

from fastapi import APIRouter

from apps.api.app.api.v1.endpoints import (
    admin,
    chat,
    companies,
    contacts,
    exports,
    google_maps,
    leads,
    sources,
    system,
)

api_v1_router = APIRouter()
api_v1_router.include_router(system.router, prefix="/system", tags=["system"])
api_v1_router.include_router(sources.router, prefix="/sources", tags=["sources"])
api_v1_router.include_router(google_maps.router, prefix="/google-maps", tags=["google-maps"])
api_v1_router.include_router(companies.router, prefix="/companies", tags=["companies"])
api_v1_router.include_router(contacts.router, prefix="/contacts", tags=["contacts"])
api_v1_router.include_router(leads.router, prefix="/leads", tags=["leads"])
api_v1_router.include_router(exports.router, prefix="/exports", tags=["exports"])
api_v1_router.include_router(chat.router, prefix="/assistant", tags=["assistant"])
api_v1_router.include_router(admin.router, prefix="/admin", tags=["admin"])
