"""Temporal configuration and task-queue registry."""

from __future__ import annotations

from dataclasses import dataclass

from packages.core.config import PlatformSettings, get_settings
from packages.workflows.contracts import (
    ALL_STAGE_NAMES,
    freshness_task_queue,
    master_task_queue,
    normalize_queue_prefix,
    stage_task_queue,
)


@dataclass(frozen=True)
class TemporalTaskQueues:
    """Resolved dedicated task queues for master, stage 1-7, and freshness workers."""

    prefix: str

    @property
    def master(self) -> str:
        return master_task_queue(self.prefix)

    @property
    def freshness(self) -> str:
        return freshness_task_queue(self.prefix)

    def for_stage(self, stage: str) -> str:
        return stage_task_queue(stage, self.prefix)

    @property
    def all_stage_queues(self) -> dict[str, str]:
        return {stage: stage_task_queue(stage, self.prefix) for stage in ALL_STAGE_NAMES}


@dataclass(frozen=True)
class TemporalClientConfig:
    """Connection settings for the Temporal Python SDK client."""

    host: str
    namespace: str
    task_queue_prefix: str
    connect_timeout_seconds: float = 10.0
    connect_retry_attempts: int = 3

    @classmethod
    def from_settings(cls, settings: PlatformSettings | None = None) -> TemporalClientConfig:
        cfg = settings or get_settings()
        return cls(
            host=cfg.temporal_host,
            namespace=cfg.temporal_namespace,
            task_queue_prefix=normalize_queue_prefix(cfg.temporal_task_queue_prefix),
        )

    @property
    def queues(self) -> TemporalTaskQueues:
        return TemporalTaskQueues(prefix=self.task_queue_prefix)
