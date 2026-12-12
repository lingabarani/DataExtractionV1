"""Temporal async client connection, retry logic, and health check helpers."""

from __future__ import annotations

import asyncio
from typing import Any

from temporalio.api.workflowservice.v1 import DescribeNamespaceRequest, GetSystemInfoRequest
from temporalio.client import Client

from packages.core.config import PlatformSettings
from packages.core.exceptions import WorkflowError
from packages.core.logging import get_logger, redact_text
from packages.integrations.temporal.config import TemporalClientConfig

_logger = get_logger("packages.integrations.temporal")


async def connect_temporal_client(
    settings: PlatformSettings | None = None,
    *,
    retry_attempts: int | None = None,
    timeout_seconds: float | None = None,
) -> Client:
    """Connect to the configured Temporal gRPC endpoint with bounded retries."""
    cfg = TemporalClientConfig.from_settings(settings)
    attempts = max(1, retry_attempts if retry_attempts is not None else cfg.connect_retry_attempts)
    timeout = timeout_seconds if timeout_seconds is not None else cfg.connect_timeout_seconds

    last_exc: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            client = await asyncio.wait_for(
                Client.connect(cfg.host, namespace=cfg.namespace),
                timeout=timeout,
            )
            _logger.info(
                "Connected to Temporal",
                extra={
                    "metadata": {
                        "host": cfg.host,
                        "namespace": cfg.namespace,
                        "attempt": attempt,
                    }
                },
            )
            return client
        except Exception as exc:
            last_exc = exc
            if attempt < attempts:
                backoff = min(2.0, 0.25 * (2 ** (attempt - 1)))
                _logger.warning(
                    "Temporal connect attempt %d/%d failed; retrying in %.2fs",
                    attempt,
                    attempts,
                    backoff,
                    extra={"metadata": {"host": cfg.host, "namespace": cfg.namespace}},
                )
                await asyncio.sleep(backoff)

    raise WorkflowError(
        f"Failed to connect to Temporal at {cfg.host} (namespace={cfg.namespace}): "
        f"{redact_text(str(last_exc))}",
        retryable=True,
        details={"host": cfg.host, "namespace": cfg.namespace, "attempts": attempts},
    ) from last_exc


async def check_temporal_health(settings: PlatformSettings | None = None) -> dict[str, Any]:
    """Verify Temporal server connectivity and configured namespace existence."""
    cfg = TemporalClientConfig.from_settings(settings)
    client = await connect_temporal_client(settings, retry_attempts=1, timeout_seconds=5.0)
    sys_info = await client.workflow_service.get_system_info(GetSystemInfoRequest())
    ns_info = await client.workflow_service.describe_namespace(
        DescribeNamespaceRequest(namespace=cfg.namespace)
    )
    return {
        "ok": True,
        "host": cfg.host,
        "namespace": ns_info.namespace_info.name,
        "server_version": sys_info.server_version,
        "queues": cfg.queues.all_stage_queues,
    }
