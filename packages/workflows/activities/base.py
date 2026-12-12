"""Shared Temporal activity utilities: heartbeats, idempotency keys, and safe logging."""

from __future__ import annotations

import hashlib
from threading import Lock
from typing import Any

from temporalio import activity

from packages.core.logging import BoundLogger, get_logger, redact_mapping
from packages.workflows.contracts import StageExecutionResult


def make_idempotency_key(
    run_id: str,
    stage: str,
    *,
    source_key: str | None = None,
    operation: str = "execute",
) -> str:
    """Compute a deterministic SHA-256 idempotency token for activity invocations."""
    raw = f"{run_id}|{stage}|{source_key or '*'}|{operation}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]


def heartbeat_progress(
    stage: str,
    *,
    step: str,
    processed: int = 0,
    total: int = 0,
    extra: dict[str, Any] | None = None,
) -> None:
    """Emit a safe progress heartbeat when executing inside a Temporal activity."""
    if not activity.in_activity():
        return
    payload: dict[str, Any] = {
        "stage": stage,
        "step": step,
        "processed": processed,
        "total": total,
    }
    if extra:
        payload["details"] = redact_mapping(extra)
    activity.heartbeat(payload)


def get_activity_logger(name: str = "packages.workflows.activities") -> BoundLogger:
    """Return a structured BoundLogger enriched with Temporal activity metadata when active."""
    base_logger = get_logger(name)
    if not activity.in_activity():
        return base_logger

    info = activity.info()
    return base_logger.bind(
        stage=info.activity_type,
        task_queue=info.task_queue,
        workflow_id=info.workflow_id,
        run_id=info.workflow_run_id,
        attempt=info.attempt,
    )


class IdempotentExecutionGuard:
    """Thread-safe in-memory idempotency guard for duplicate foundation activity calls."""

    def __init__(self, max_entries: int = 2048) -> None:
        self._max_entries = max_entries
        self._lock = Lock()
        self._completed: dict[str, StageExecutionResult] = {}

    def get(self, key: str) -> StageExecutionResult | None:
        with self._lock:
            return self._completed.get(key)

    def record(self, key: str, result: StageExecutionResult) -> None:
        with self._lock:
            if len(self._completed) >= self._max_entries and key not in self._completed:
                oldest = next(iter(self._completed))
                del self._completed[oldest]
            self._completed[key] = result

    def clear(self) -> None:
        with self._lock:
            self._completed.clear()
