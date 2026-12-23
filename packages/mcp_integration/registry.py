"""
Authoritative MCP Server Registry.
Default-deny governance over external and first-party MCP servers, with
optional PostgreSQL persistence in `raw_dataextraction.mcp_servers`.
"""

from __future__ import annotations

import json
import logging
import os
import sys
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from packages.mcp_integration.contracts import McpServerConfig
from packages.mcp_integration.security import mask_secret_value, resolve_secret_from_env_or_vault

logger = logging.getLogger("dataextraction.mcp.registry")

_NPX_CMD = "npx.cmd" if os.name == "nt" else "npx"


DEFAULT_MCP_SERVERS: List[McpServerConfig] = [
    McpServerConfig(
        server_id="dataextraction_first_party",
        name="DataExtraction First-Party Intelligence MCP",
        transport="stdio",
        endpoint_or_command=sys.executable,
        args=["-m", "packages.mcp_integration.server"],
        enabled=True,
        approval_status="approved_pilot",
        connector_version="1.0.0",
        source_system="DATAEXTRACTION_MASTER",
        allowed_tools=[
            "search_companies",
            "get_company_profile",
            "search_companies_by_industry",
            "get_company_contacts",
            "get_company_locations",
            "get_company_hierarchy",
            "get_company_contracts",
            "get_company_sources",
            "get_company_freshness",
        ],
        auth_type="none",
        rate_limit_rps=10.0,
    ),
    McpServerConfig(
        server_id="sec_edgar_edgartools",
        name="SEC EDGAR (edgartools MIT pilot)",
        transport="stdio",
        endpoint_or_command=sys.executable,
        args=["-m", "edgar.ai"],
        enabled=True,
        approval_status="approved_pilot",
        connector_version="6.7.0",
        source_system="SEC_EDGAR",
        allowed_tools=["edgar_company", "edgar_search", "edgar_filing", "edgar_trends"],
        secret_ref="SEC_USER_AGENT",
        auth_type="api_key_header",
        rate_limit_rps=5.0,
        timeout_seconds=45.0,
    ),
    McpServerConfig(
        server_id="sam_gov_pilot",
        name="SAM.gov & Federal Contracting MCP Pilot",
        transport="stdio",
        endpoint_or_command=_NPX_CMD,
        args=["-y", "@cliwant/mcp-sam-gov@1.17.0"],
        enabled=True,
        approval_status="approved_pilot",
        connector_version="1.17.0",
        source_system="SAM_GOV",
        allowed_tools=[
            "sam_search_opportunities",
            "sam_lookup_organization",
            "usas_search_awards",
            "usas_search_individual_awards",
        ],
        secret_ref="SAM_GOV_API_KEY",
        auth_type="api_key_header",
        rate_limit_rps=2.0,
        timeout_seconds=45.0,
    ),
    McpServerConfig(
        server_id="denue_pilot",
        name="INEGI DENUE Lookup MCP Pilot",
        transport="stdio",
        endpoint_or_command=_NPX_CMD,
        args=["-y", "@pipeworx/mcp-denue@0.2.1"],
        enabled=False,
        approval_status="default_deny",
        connector_version="0.2.1",
        source_system="MX:denue",
        allowed_tools=[
            "denue_search_by_name",
            "denue_search_nearby",
            "denue_search_in_state",
            "denue_establishment",
            "denue_count",
        ],
        secret_ref="DENUE_API_TOKEN",
        auth_type="api_key_header",
        rate_limit_rps=2.0,
        timeout_seconds=45.0,
    ),
    McpServerConfig(
        server_id="nonprofit_explorer_pilot",
        name="ProPublica Nonprofit Explorer MCP (Apache-2.0 Pilot)",
        transport="stdio",
        endpoint_or_command=_NPX_CMD,
        args=["-y", "@cyanheads/nonprofit-explorer-mcp-server@0.4.1"],
        enabled=True,
        approval_status="approved_pilot",
        connector_version="0.4.1",
        source_system="PROPUBLICA_990",
        allowed_tools=[
            "nonprofit_search_organizations",
            "nonprofit_get_organization",
            "nonprofit_get_filings",
        ],
        auth_type="none",
        rate_limit_rps=2.0,
        timeout_seconds=45.0,
    ),
]


class McpServerRegistry:
    """In-memory + PostgreSQL-backed registry for MCP server definitions and health."""

    def __init__(self, servers: Optional[List[McpServerConfig]] = None):
        self._servers: Dict[str, McpServerConfig] = {
            s.server_id: s.model_copy(deep=True)
            for s in (servers if servers is not None else DEFAULT_MCP_SERVERS)
        }
        self._telemetry: Dict[str, Dict[str, Any]] = {}

    def list_servers(self) -> List[McpServerConfig]:
        return list(self._servers.values())

    def get(self, server_id: str) -> Optional[McpServerConfig]:
        return self._servers.get(server_id)

    def register(self, cfg: McpServerConfig) -> McpServerConfig:
        self._servers[cfg.server_id] = cfg
        return cfg

    def set_enabled(self, server_id: str, enabled: bool) -> McpServerConfig:
        cfg = self._servers.get(server_id)
        if not cfg:
            raise KeyError(f"Unknown MCP server: {server_id}")
        if enabled and cfg.approval_status not in ("approved_pilot", "optional"):
            raise PermissionError(f"Cannot enable unapproved MCP server '{server_id}'")
        updated = cfg.model_copy(update={"enabled": bool(enabled)})
        self._servers[server_id] = updated
        return updated

    def record_telemetry(
        self,
        server_id: str,
        *,
        ok: bool,
        latency_ms: float,
        error: Optional[str] = None,
    ) -> None:
        t = self._telemetry.setdefault(
            server_id,
            {
                "last_health_status": "unknown",
                "last_success_at": None,
                "last_error": None,
                "request_count": 0,
                "error_count": 0,
                "avg_latency_ms": 0.0,
            },
        )
        n = t["request_count"]
        t["avg_latency_ms"] = round(((t["avg_latency_ms"] * n) + latency_ms) / (n + 1), 2)
        t["request_count"] = n + 1
        if ok:
            t["last_health_status"] = "healthy"
            t["last_success_at"] = datetime.now(timezone.utc).isoformat()
            t["last_error"] = None
        else:
            t["error_count"] += 1
            t["last_health_status"] = "degraded"
            t["last_error"] = error

    def summary(self) -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        for cfg in self._servers.values():
            secret_val = resolve_secret_from_env_or_vault(cfg.secret_ref)
            t = self._telemetry.get(cfg.server_id, {})
            rows.append(
                {
                    "server_id": cfg.server_id,
                    "name": cfg.name,
                    "transport": cfg.transport,
                    "source_system": cfg.source_system,
                    "enabled": cfg.enabled,
                    "approval_status": cfg.approval_status,
                    "connector_version": cfg.connector_version,
                    "allowed_tools": list(cfg.allowed_tools),
                    "secret_ref": cfg.secret_ref,
                    "secret_configured": bool(secret_val),
                    "masked_credential": mask_secret_value(secret_val),
                    "credential_expires_at": cfg.credential_expires_at.isoformat() if cfg.credential_expires_at else None,
                    "last_health_status": t.get("last_health_status", "unknown"),
                    "last_success_at": t.get("last_success_at"),
                    "last_error": t.get("last_error"),
                    "request_count": t.get("request_count", 0),
                    "error_count": t.get("error_count", 0),
                    "avg_latency_ms": t.get("avg_latency_ms", 0.0),
                }
            )
        return rows


_DEFAULT_REGISTRY: Optional[McpServerRegistry] = None


def get_mcp_registry() -> McpServerRegistry:
    global _DEFAULT_REGISTRY
    if _DEFAULT_REGISTRY is None:
        _DEFAULT_REGISTRY = McpServerRegistry()
    return _DEFAULT_REGISTRY
