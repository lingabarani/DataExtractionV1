"""
Unified Resilient MCP Client Manager using the official Python `mcp` SDK.
Supports:
  - Local subprocess `stdio` transport
  - Authenticated `streamable_http` transport
  - Tool discovery & JSON Schema validation
  - Bounded concurrency, rate limiting, circuit breaker, and retries
  - Untrusted tool-response sanitization & provenance tracing
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from packages.mcp_integration.contracts import (
    McpInvocationRequest,
    McpInvocationResult,
    McpServerConfig,
    McpToolDescriptor,
)
from packages.mcp_integration.registry import McpServerRegistry, get_mcp_registry
from packages.mcp_integration.security import (
    McpSecurityError,
    enforce_tool_allowlist,
    resolve_secret_from_env_or_vault,
    sanitize_untrusted_payload,
    validate_server_config_security,
    validate_tool_arguments,
)

logger = logging.getLogger("dataextraction.mcp.client")


class McpCircuitOpenError(RuntimeError):
    """Raised when an MCP server's circuit breaker is open."""


class McpInvocationError(RuntimeError):
    """Raised when an MCP invocation fails after bounded retries."""


@dataclass
class _CircuitState:
    failures: int = 0
    opened_at: Optional[float] = None


class McpClientManager:
    """Manages secure, rate-limited, circuit-broken MCP sessions."""

    def __init__(
        self,
        registry: Optional[McpServerRegistry] = None,
        *,
        failure_threshold: int = 5,
        recovery_timeout_seconds: float = 60.0,
        max_retries: int = 2,
        allow_localhost_http: bool = False,
    ):
        self.registry = registry or get_mcp_registry()
        self.failure_threshold = failure_threshold
        self.recovery_timeout_seconds = recovery_timeout_seconds
        self.max_retries = max_retries
        self.allow_localhost_http = allow_localhost_http
        self._semaphores: Dict[str, asyncio.Semaphore] = {}
        self._last_call_ts: Dict[str, float] = {}
        self._circuits: Dict[str, _CircuitState] = {}

    def _get_semaphore(self, cfg: McpServerConfig) -> asyncio.Semaphore:
        sem = self._semaphores.get(cfg.server_id)
        if sem is None:
            sem = asyncio.Semaphore(cfg.max_concurrency)
            self._semaphores[cfg.server_id] = sem
        return sem

    def _check_circuit(self, server_id: str) -> None:
        st = self._circuits.setdefault(server_id, _CircuitState())
        if st.opened_at is not None:
            if (time.monotonic() - st.opened_at) < self.recovery_timeout_seconds:
                raise McpCircuitOpenError(f"Circuit breaker open for MCP server '{server_id}'")
            st.opened_at = None
            st.failures = 0

    def _record_success(self, server_id: str, latency_ms: float) -> None:
        st = self._circuits.setdefault(server_id, _CircuitState())
        st.failures = 0
        st.opened_at = None
        self.registry.record_telemetry(server_id, ok=True, latency_ms=latency_ms)

    def _record_failure(self, server_id: str, latency_ms: float, error: str) -> None:
        st = self._circuits.setdefault(server_id, _CircuitState())
        st.failures += 1
        if st.failures >= self.failure_threshold:
            st.opened_at = time.monotonic()
        self.registry.record_telemetry(server_id, ok=False, latency_ms=latency_ms, error=error)

    async def _throttle(self, cfg: McpServerConfig) -> None:
        min_interval = 1.0 / max(cfg.rate_limit_rps, 0.1)
        last = self._last_call_ts.get(cfg.server_id, 0.0)
        elapsed = time.monotonic() - last
        if elapsed < min_interval:
            await asyncio.sleep(min_interval - elapsed)
        self._last_call_ts[cfg.server_id] = time.monotonic()

    def _build_auth_headers(self, cfg: McpServerConfig) -> Dict[str, str]:
        if cfg.auth_type == "none":
            return {}
        secret = resolve_secret_from_env_or_vault(cfg.secret_ref)
        if not secret:
            raise McpSecurityError(f"Missing required credential '{cfg.secret_ref}' for '{cfg.server_id}'")
        if cfg.auth_type == "bearer":
            return {"Authorization": f"Bearer {secret}"}
        if cfg.auth_type == "api_key_header":
            return {"X-API-Key": secret}
        return {"Authorization": f"Bearer {secret}"}

    @asynccontextmanager
    async def _open_session(self, cfg: McpServerConfig):
        if cfg.transport == "stdio":
            import os
            env = dict(os.environ)
            if cfg.secret_ref:
                secret = resolve_secret_from_env_or_vault(cfg.secret_ref)
                if secret:
                    env[cfg.secret_ref] = secret
            if cfg.secret_ref == "SEC_USER_AGENT" and not env.get("EDGAR_IDENTITY"):
                from packages.infrastructure.config_manager import config_manager
                env["EDGAR_IDENTITY"] = config_manager.get_sec_user_agent()
            params = StdioServerParameters(
                command=cfg.endpoint_or_command,
                args=cfg.args,
                env=env,
            )
            async with stdio_client(params) as (read_stream, write_stream):
                async with ClientSession(read_stream, write_stream) as session:
                    await asyncio.wait_for(session.initialize(), timeout=cfg.timeout_seconds)
                    yield session
        elif cfg.transport == "streamable_http":
            from mcp.client.streamable_http import streamablehttp_client

            headers = self._build_auth_headers(cfg)
            async with streamablehttp_client(
                cfg.endpoint_or_command,
                headers=headers,
                timeout=cfg.timeout_seconds,
            ) as (read_stream, write_stream, _):
                async with ClientSession(read_stream, write_stream) as session:
                    await asyncio.wait_for(session.initialize(), timeout=cfg.timeout_seconds)
                    yield session
        else:
            raise McpSecurityError(f"Unsupported transport: {cfg.transport}")

    async def discover_tools(self, server_id: str) -> List[McpToolDescriptor]:
        cfg = self.registry.get(server_id)
        if not cfg:
            raise KeyError(f"Unknown MCP server: {server_id}")
        validate_server_config_security(cfg, allow_localhost_http=self.allow_localhost_http)

        async with self._open_session(cfg) as session:
            resp = await asyncio.wait_for(session.list_tools(), timeout=cfg.timeout_seconds)
            allowed = set(cfg.allowed_tools)
            return [
                McpToolDescriptor(
                    name=t.name,
                    description=t.description or "",
                    input_schema=dict(t.inputSchema or {}),
                )
                for t in resp.tools
                if t.name in allowed
            ]

    async def invoke(
        self,
        request: McpInvocationRequest,
        *,
        conn: Optional[Any] = None,
        validate_schema: bool = False,
    ) -> McpInvocationResult:
        cfg = self.registry.get(request.server_id)
        if not cfg:
            raise KeyError(f"Unknown MCP server: {request.server_id}")

        validate_server_config_security(cfg, allow_localhost_http=self.allow_localhost_http)
        enforce_tool_allowlist(cfg, request.tool_name)
        self._check_circuit(cfg.server_id)

        trace_id = request.trace_id or f"mcp_{uuid.uuid4().hex[:16]}"
        sem = self._get_semaphore(cfg)
        last_exc: Optional[Exception] = None

        async with sem:
            for attempt in range(self.max_retries + 1):
                started = time.monotonic()
                try:
                    await self._throttle(cfg)
                    async with self._open_session(cfg) as session:
                        if validate_schema:
                            tools = await asyncio.wait_for(session.list_tools(), timeout=cfg.timeout_seconds)
                            match = next((t for t in tools.tools if t.name == request.tool_name), None)
                            if match is None:
                                raise McpSecurityError(f"Tool '{request.tool_name}' not exported by '{cfg.server_id}'")
                            validate_tool_arguments(request.arguments, dict(match.inputSchema or {}))

                        call_res = await asyncio.wait_for(
                            session.call_tool(request.tool_name, arguments=request.arguments),
                            timeout=cfg.timeout_seconds,
                        )

                    raw_extracted: Any = {}
                    if getattr(call_res, "structuredContent", None) is not None:
                        raw_extracted = call_res.structuredContent
                        if (
                            isinstance(raw_extracted, dict)
                            and set(raw_extracted.keys()) == {"result"}
                            and isinstance(raw_extracted["result"], str)
                        ):
                            try:
                                raw_extracted = json.loads(raw_extracted["result"])
                            except Exception:
                                pass
                    elif getattr(call_res, "content", None):
                        texts = [getattr(c, "text", str(c)) for c in call_res.content]
                        joined = "\n".join(texts).strip()
                        try:
                            raw_extracted = json.loads(joined)
                        except Exception:
                            raw_extracted = {"text": joined}

                    if getattr(call_res, "isError", False):
                        raise McpInvocationError(f"MCP tool '{request.tool_name}' returned error: {raw_extracted}")

                    clean_payload, truncated = sanitize_untrusted_payload(raw_extracted)
                    latency_ms = round((time.monotonic() - started) * 1000.0, 2)
                    self._record_success(cfg.server_id, latency_ms)
                    self._write_audit(conn, request, trace_id, "success", latency_ms, None)

                    return McpInvocationResult(
                        server_id=cfg.server_id,
                        connector_version=cfg.connector_version,
                        tool_name=request.tool_name,
                        source_system=cfg.source_system,
                        trace_id=trace_id,
                        retrieved_at=datetime.now(timezone.utc).isoformat(),
                        latency_ms=latency_ms,
                        payload=clean_payload,
                        truncated=truncated,
                    )
                except (McpSecurityError, McpCircuitOpenError):
                    raise
                except Exception as exc:
                    last_exc = exc
                    latency_ms = round((time.monotonic() - started) * 1000.0, 2)
                    self._record_failure(cfg.server_id, latency_ms, str(exc))
                    self._write_audit(conn, request, trace_id, "error", latency_ms, str(exc))
                    if attempt < self.max_retries:
                        await asyncio.sleep(0.25 * (2 ** attempt))

        raise McpInvocationError(
            f"MCP invocation failed for {cfg.server_id}.{request.tool_name}: {last_exc}"
        ) from last_exc

    async def check_health(self, server_id: str) -> Dict[str, Any]:
        started = time.monotonic()
        try:
            tools = await self.discover_tools(server_id)
            latency_ms = round((time.monotonic() - started) * 1000.0, 2)
            self.registry.record_telemetry(server_id, ok=True, latency_ms=latency_ms)
            return {
                "server_id": server_id,
                "status": "healthy",
                "tool_count": len(tools),
                "tools": [t.name for t in tools],
                "latency_ms": latency_ms,
            }
        except Exception as exc:
            latency_ms = round((time.monotonic() - started) * 1000.0, 2)
            self.registry.record_telemetry(server_id, ok=False, latency_ms=latency_ms, error=str(exc))
            return {
                "server_id": server_id,
                "status": "unhealthy",
                "error": str(exc),
                "latency_ms": latency_ms,
            }

    @staticmethod
    def _write_audit(
        conn: Optional[Any],
        request: McpInvocationRequest,
        trace_id: str,
        status: str,
        latency_ms: float,
        error_message: Optional[str],
    ) -> None:
        if conn is None:
            return
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO raw_dataextraction.mcp_invocation_audit (
                        trace_id, tenant_id, actor_id, server_id, tool_name,
                        status, latency_ms, error_message
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        trace_id,
                        request.tenant_id,
                        request.actor_id,
                        request.server_id,
                        request.tool_name,
                        status,
                        latency_ms,
                        error_message,
                    ),
                )
            conn.commit()
        except Exception as exc:
            logger.debug("MCP audit write skipped: %s", exc)
            try:
                conn.rollback()
            except Exception:
                pass


_DEFAULT_MANAGER: Optional[McpClientManager] = None


def get_mcp_client_manager() -> McpClientManager:
    global _DEFAULT_MANAGER
    if _DEFAULT_MANAGER is None:
        _DEFAULT_MANAGER = McpClientManager()
    return _DEFAULT_MANAGER
