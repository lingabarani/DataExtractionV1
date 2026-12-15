"""Validated bootstrap for the common target worker runtime."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from dataextraction_core.configuration import Settings, load_settings

from .health import HealthSnapshot, HealthState
from .lifecycle import LifecycleState, WorkerLifecycle
from .registry import PoolRegistry


@dataclass(slots=True)
class WorkerBootstrap:
    settings: Settings
    registry: PoolRegistry
    lifecycle: WorkerLifecycle

    @classmethod
    def load(cls, configuration_dir: Path, pool_config: Path) -> "WorkerBootstrap":
        settings = load_settings(configuration_dir)
        registry = PoolRegistry.from_yaml(pool_config)
        return cls(settings=settings, registry=registry, lifecycle=WorkerLifecycle())

    def validate_configuration(self) -> HealthSnapshot:
        """Report validated settings and pool definitions, without worker readiness."""
        return self.health()

    def begin_shutdown(self) -> HealthSnapshot:
        self.lifecycle.begin_draining()
        return self.health()

    def stop(self) -> HealthSnapshot:
        self.lifecycle.mark_stopped()
        return self.health()

    def health(self) -> HealthSnapshot:
        state = {
            LifecycleState.STARTING: HealthState.STARTING,
            LifecycleState.RUNNING: HealthState.NOT_READY,
            LifecycleState.DRAINING: HealthState.DRAINING,
            LifecycleState.STOPPED: HealthState.NOT_READY,
        }[self.lifecycle.state]
        return HealthSnapshot(
            state=state,
            registered_pools=0,
            configured_pools=len(self.registry.profiles),
            detail="Temporal workers and activities are not registered",
        )
