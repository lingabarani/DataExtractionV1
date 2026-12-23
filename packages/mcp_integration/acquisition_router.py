"""
Configuration-Driven Acquisition Strategy Router.
Selects among BULK_DOWNLOAD, DIRECT_API, MCP_TOOL, and PERMITTED_WEB
without duplicating collection or bypassing source restrictions.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, Optional

from packages.mcp_integration.contracts import AcquisitionStrategy
from packages.mcp_integration.registry import McpServerRegistry, get_mcp_registry


@dataclass(frozen=True)
class AcquisitionContext:
    source_id: str
    operation: Literal["full_refresh", "incremental_sync", "targeted_lookup", "website_enrichment"]
    estimated_records: int = 1
    freshness_hours: int = 24
    has_bulk_archive: bool = False
    has_direct_api: bool = True
    mcp_server_id: Optional[str] = None
    prohibited_bulk: bool = False
    api_quota_exhausted: bool = False
    requires_website_render: bool = False


class AcquisitionStrategyRouter:
    """Deterministic policy router selecting the single optimal acquisition strategy."""

    def __init__(self, registry: Optional[McpServerRegistry] = None):
        self.registry = registry or get_mcp_registry()

    def select(self, ctx: AcquisitionContext) -> AcquisitionStrategy:
        if ctx.prohibited_bulk and ctx.operation == "full_refresh":
            raise PermissionError(f"Bulk acquisition is prohibited for source '{ctx.source_id}'")

        # 1. Full dataset ingestion / large-scale refreshes -> Bulk downloader
        if ctx.operation == "full_refresh" or ctx.estimated_records >= 5_000:
            if ctx.has_bulk_archive and not ctx.prohibited_bulk:
                return AcquisitionStrategy.BULK_DOWNLOAD
            if ctx.has_direct_api and not ctx.api_quota_exhausted:
                return AcquisitionStrategy.DIRECT_API

        # 2. Website enrichment -> Permitted HTTPX/Playwright web extraction
        if ctx.operation == "website_enrichment" or ctx.requires_website_render:
            return AcquisitionStrategy.PERMITTED_WEB

        # 3. Targeted lookup / enrichment -> Approved & enabled MCP tool when available
        if ctx.operation == "targeted_lookup" and ctx.mcp_server_id:
            srv = self.registry.get(ctx.mcp_server_id)
            if srv and srv.enabled and srv.approval_status in ("approved_pilot", "optional"):
                return AcquisitionStrategy.MCP_TOOL

        # 4. Default structured incremental collection -> Direct API
        if ctx.has_direct_api and not ctx.api_quota_exhausted:
            return AcquisitionStrategy.DIRECT_API

        raise RuntimeError(f"No permitted acquisition strategy available for source '{ctx.source_id}'")
