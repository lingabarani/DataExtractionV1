"""
DataExtraction — Admin MCP Server Registry & Telemetry Router
===========================================================
Admin-only endpoints for registering, enabling/disabling, health-testing,
and monitoring MCP servers and their allowlisted tools.
Never exposes full API keys or tokens in responses or logs.
"""

from __future__ import annotations

import logging
from typing import Any, Dict

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel

from packages.api.dependencies import UserPrincipal, require_admin
from packages.mcp_integration.client import get_mcp_client_manager
from packages.mcp_integration.contracts import McpServerConfig
from packages.mcp_integration.registry import get_mcp_registry
from packages.mcp_integration.security import McpSecurityError

logger = logging.getLogger("dataextraction.api.mcp")

router = APIRouter(prefix="/api/mcp", tags=["MCP"])


class ToggleMcpRequest(BaseModel):
    enabled: bool


@router.get("/servers")
def list_mcp_servers(_admin: UserPrincipal = Depends(require_admin)) -> Dict[str, Any]:
    """List all registered MCP servers with masked credential status and health telemetry."""
    servers = get_mcp_registry().summary()
    return {"servers": servers, "total": len(servers)}


@router.post("/servers", status_code=status.HTTP_201_CREATED)
def register_mcp_server(
    payload: McpServerConfig,
    _admin: UserPrincipal = Depends(require_admin),
) -> Dict[str, Any]:
    """Register or update an MCP server configuration (credentials referenced by env/vault name only)."""
    cfg = get_mcp_registry().register(payload)
    return {"registered": True, "server_id": cfg.server_id, "approval_status": cfg.approval_status}


@router.post("/servers/{server_id}/toggle")
def toggle_mcp_server(
    server_id: str,
    body: ToggleMcpRequest,
    _admin: UserPrincipal = Depends(require_admin),
) -> Dict[str, Any]:
    """Enable or disable an approved MCP server."""
    try:
        updated = get_mcp_registry().set_enabled(server_id, body.enabled)
        return {"server_id": updated.server_id, "enabled": updated.enabled}
    except KeyError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except PermissionError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc


@router.post("/servers/{server_id}/test")
async def test_mcp_server(
    server_id: str,
    _admin: UserPrincipal = Depends(require_admin),
) -> Dict[str, Any]:
    """Test MCP server connectivity and discover allowlisted tools."""
    reg = get_mcp_registry()
    if reg.get(server_id) is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Unknown MCP server '{server_id}'")
    try:
        return await get_mcp_client_manager().check_health(server_id)
    except McpSecurityError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
