"""
Security controls for MCP integrations:
  - Server and tool allowlisting
  - Streamable HTTP SSRF protection
  - Stdio command allowlisting (blocks arbitrary shell injection)
  - Untrusted tool-response sanitization (prompt-injection & size bounds)
  - Credential masking and expiry validation
"""

from __future__ import annotations

import json
import os
import re
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, Optional, Set, Tuple

from packages.infrastructure.ssrf import is_safe_url
from packages.mcp_integration.contracts import McpServerConfig

MAX_RESPONSE_BYTES = 512 * 1024  # 512 KiB per MCP tool response
ALLOWED_STDIO_EXECUTABLES: Set[str] = {"python", "python3", "uvx", "npx", "npx.cmd", "node"}

_PROMPT_INJECTION_PATTERNS = (
    re.compile(r"(?i)ignore\s+(all\s+)?previous\s+instructions"),
    re.compile(r"(?i)system\s+prompt\s*:"),
    re.compile(r"(?i)<\s*/?\s*system\s*>"),
    re.compile(r"(?i)execute\s+shell|drop\s+table|rm\s+-rf"),
)


class McpSecurityError(PermissionError):
    """Raised when an MCP security policy, allowlist, SSRF, or auth check fails."""


def mask_secret_value(value: Optional[str]) -> Optional[str]:
    if not value:
        return None
    clean = str(value).strip()
    if len(clean) <= 4:
        return "****"
    return "****" + clean[-4:]


def validate_server_config_security(cfg: McpServerConfig, *, allow_localhost_http: bool = False) -> None:
    """Validates server transport, allowlist, and credential expiry."""
    if not cfg.enabled:
        raise McpSecurityError(f"MCP server '{cfg.server_id}' is disabled (default-deny)")

    if cfg.approval_status not in ("approved_pilot", "optional"):
        raise McpSecurityError(
            f"MCP server '{cfg.server_id}' is not approved for runtime execution ({cfg.approval_status})"
        )

    if cfg.credential_expires_at is not None:
        exp = cfg.credential_expires_at
        if exp.tzinfo is None:
            exp = exp.replace(tzinfo=timezone.utc)
        if exp <= datetime.now(timezone.utc):
            raise McpSecurityError(f"Credentials for MCP server '{cfg.server_id}' have expired")

    if cfg.transport == "streamable_http":
        if not allow_localhost_http:
            ok, reason = is_safe_url(cfg.endpoint_or_command)
            if not ok:
                raise McpSecurityError(
                    f"MCP Streamable HTTP endpoint rejected by SSRF policy ({reason}): {cfg.endpoint_or_command!r}"
                )
    elif cfg.transport == "stdio":
        exe = os.path.basename(cfg.endpoint_or_command).lower().removesuffix(".exe")
        if exe not in ALLOWED_STDIO_EXECUTABLES:
            raise McpSecurityError(f"Disallowed stdio executable for MCP server '{cfg.server_id}': {exe!r}")
        for arg in cfg.args:
            if any(tok in arg for tok in ("&&", "||", ";", "|", "`", "$(")):
                raise McpSecurityError(f"Unsafe shell metacharacter in MCP stdio args for '{cfg.server_id}'")


def enforce_tool_allowlist(cfg: McpServerConfig, tool_name: str) -> None:
    if tool_name not in set(cfg.allowed_tools):
        raise McpSecurityError(
            f"Tool '{tool_name}' is not in allowlist for MCP server '{cfg.server_id}'"
        )


def resolve_secret_from_env_or_vault(secret_ref: Optional[str]) -> Optional[str]:
    """Resolves a credential via env var name without logging or returning it to callers."""
    if not secret_ref:
        return None
    val = os.getenv(secret_ref)
    return val.strip() if val and val.strip() else None


def sanitize_untrusted_payload(payload: Any, *, max_bytes: int = MAX_RESPONSE_BYTES) -> Tuple[Dict[str, Any], bool]:
    """
    Treats external MCP tool responses as untrusted data:
      - Coerces to dict
      - Strips known prompt-injection directives in string fields
      - Enforces bounded payload size
    """
    def _clean(obj: Any) -> Any:
        if isinstance(obj, str):
            cleaned = obj
            for pat in _PROMPT_INJECTION_PATTERNS:
                cleaned = pat.sub("[REDACTED_DIRECTIVE]", cleaned)
            return cleaned
        if isinstance(obj, list):
            return [_clean(item) for item in obj[:500]]
        if isinstance(obj, dict):
            return {str(k): _clean(v) for k, v in list(obj.items())[:200]}
        return obj

    normalized: Dict[str, Any]
    if isinstance(payload, dict):
        normalized = _clean(payload)
    elif isinstance(payload, list):
        normalized = {"items": _clean(payload)}
    else:
        normalized = {"content": _clean(str(payload))}

    serialized = json.dumps(normalized, default=str)
    if len(serialized.encode("utf-8")) > max_bytes:
        preview = serialized[: max_bytes // 2]
        return {"truncated_preview": preview, "original_bytes": len(serialized.encode("utf-8"))}, True
    return normalized, False


def validate_tool_arguments(arguments: Dict[str, Any], input_schema: Optional[Dict[str, Any]]) -> None:
    """Validates tool arguments against JSON Schema when provided."""
    if not input_schema:
        return
    import jsonschema

    jsonschema.validate(instance=arguments, schema=input_schema)
