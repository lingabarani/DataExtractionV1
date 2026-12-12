"""Deterministic, sandbox-safe logging helpers for Temporal workflows."""

from __future__ import annotations

from typing import Any

from temporalio import workflow


def log_workflow_event(
    message: str,
    *,
    stage: str | None = None,
    run_id: str | None = None,
    **details: Any,
) -> None:
    """Emit a replay-safe Temporal workflow log entry without leaking sensitive fields."""
    safe_details = {
        k: ("[REDACTED]" if _is_sensitive_key(k) else v)
        for k, v in details.items()
    }
    context_parts: list[str] = []
    if run_id:
        context_parts.append(f"run={run_id}")
    if stage:
        context_parts.append(f"stage={stage}")
    for key, val in safe_details.items():
        context_parts.append(f"{key}={val}")

    prefix = f"[{' '.join(context_parts)}] " if context_parts else ""
    workflow.logger.info("%s%s", prefix, message)


def _is_sensitive_key(key: str) -> bool:
    lowered = key.lower()
    return any(tok in lowered for tok in ("password", "secret", "token", "api_key", "auth"))
