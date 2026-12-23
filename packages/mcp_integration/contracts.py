"""
Typed contracts and canonical Stage 1 observation normalization for MCP tools.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Literal, Optional

from pydantic import BaseModel, Field

from packages.infrastructure.raw_observation import build_raw_observation


class AcquisitionStrategy(str, Enum):
    BULK_DOWNLOAD = "bulk_download"
    DIRECT_API = "direct_api"
    MCP_TOOL = "mcp_tool"
    PERMITTED_WEB = "permitted_web"


class McpServerConfig(BaseModel):
    server_id: str
    name: str
    transport: Literal["stdio", "streamable_http"]
    endpoint_or_command: str
    args: List[str] = Field(default_factory=list)
    enabled: bool = False
    approval_status: Literal["approved_pilot", "optional", "default_deny", "rejected"] = "default_deny"
    connector_version: str = "1.0.0"
    source_system: str
    allowed_tools: List[str] = Field(default_factory=list)
    secret_ref: Optional[str] = None
    auth_type: Literal["none", "bearer", "api_key_header", "oauth"] = "none"
    credential_expires_at: Optional[datetime] = None
    rate_limit_rps: float = Field(default=2.0, gt=0.0, le=50.0)
    timeout_seconds: float = Field(default=30.0, gt=0.5, le=300.0)
    max_concurrency: int = Field(default=2, ge=1, le=16)


class McpToolDescriptor(BaseModel):
    name: str
    description: str = ""
    input_schema: Dict[str, Any] = Field(default_factory=dict)


class McpInvocationRequest(BaseModel):
    server_id: str
    tool_name: str
    arguments: Dict[str, Any] = Field(default_factory=dict)
    tenant_id: str = "default"
    actor_id: Optional[str] = None
    trace_id: Optional[str] = None


class McpInvocationResult(BaseModel):
    server_id: str
    connector_version: str
    tool_name: str
    source_system: str
    trace_id: str
    retrieved_at: str
    latency_ms: float
    payload: Dict[str, Any]
    truncated: bool = False


def normalize_mcp_to_raw_observation(
    *,
    result: McpInvocationResult,
    external_id: str,
    entity_type: str = "company",
    classification_system: Optional[str] = None,
    classification_code: Optional[str] = None,
    source_permissions: str = "public_authorized",
    source_url: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Normalizes an MCP tool result into the canonical Stage 1 raw_observation
    contract, preserving source provenance, acquisition method, and explicit
    classification system (e.g., SCIAN vs NAICS vs SIC).
    """
    envelope_payload: Dict[str, Any] = {
        "acquisition_method": AcquisitionStrategy.MCP_TOOL.value,
        "source_system": result.source_system,
        "mcp_server_id": result.server_id,
        "mcp_server_version": result.connector_version,
        "mcp_tool_name": result.tool_name,
        "execution_trace_id": result.trace_id,
        "source_permissions": source_permissions,
        "retrieved_at": result.retrieved_at,
        "data": result.payload,
    }
    if classification_system or classification_code:
        envelope_payload["classification"] = {
            "system": classification_system,
            "code": classification_code,
        }

    obs = build_raw_observation(
        source_id=result.source_system,
        external_id=external_id,
        raw_payload=envelope_payload,
        artifact_ref=f"mcp://{result.server_id}/{result.tool_name}/{result.trace_id}",
        entity_type=entity_type,
        source_url=source_url,
        collected_at=datetime.fromisoformat(result.retrieved_at)
        if result.retrieved_at
        else datetime.now(timezone.utc),
    )
    return obs
