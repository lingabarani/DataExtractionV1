"""Readiness state for the common worker runtime."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class HealthState(StrEnum):
    STARTING = "starting"
    READY = "ready"
    DRAINING = "draining"
    NOT_READY = "not_ready"


@dataclass(frozen=True, slots=True)
class HealthSnapshot:
    state: HealthState
    registered_pools: int
    configured_pools: int
    detail: str = ""

    @property
    def ready(self) -> bool:
        return self.state is HealthState.READY and self.registered_pools > 0
