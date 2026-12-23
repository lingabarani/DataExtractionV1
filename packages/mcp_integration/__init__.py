"""
DataExtraction — Unified Enterprise MCP Integration Package
===========================================================
Provides:
  - MCP server registry & allowlist governance (`registry.py`)
  - Security & untrusted payload sanitization (`security.py`)
  - Typed contracts & canonical observation normalization (`contracts.py`)
  - Resilient MCP client with stdio + Streamable HTTP, rate limiting,
    circuit breaker, retries, and health telemetry (`client.py`)
  - Configuration-driven acquisition strategy router (`acquisition_router.py`)
  - First-party DataExtraction MCP server (`server.py`)
"""

from packages.mcp_integration.contracts import (
    AcquisitionStrategy,
    McpInvocationRequest,
    McpInvocationResult,
    McpServerConfig,
    McpToolDescriptor,
    normalize_mcp_to_raw_observation,
)
from packages.mcp_integration.registry import McpServerRegistry, get_mcp_registry
from packages.mcp_integration.client import McpClientManager, get_mcp_client_manager
from packages.mcp_integration.acquisition_router import AcquisitionStrategyRouter, AcquisitionContext

__all__ = [
    "AcquisitionStrategy",
    "AcquisitionStrategyRouter",
    "AcquisitionContext",
    "McpInvocationRequest",
    "McpInvocationResult",
    "McpServerConfig",
    "McpToolDescriptor",
    "McpServerRegistry",
    "McpClientManager",
    "get_mcp_registry",
    "get_mcp_client_manager",
    "normalize_mcp_to_raw_observation",
]
