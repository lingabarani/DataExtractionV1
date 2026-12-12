"""Deterministic, sandbox-safe Temporal workflow contracts and task-queue naming."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any


class StageName(StrEnum):
    """Canonical seven processing stages for the DataExtraction B2B pipeline."""

    STAGE_1_DISCOVERY = "stage_1_discovery"
    STAGE_2_ENRICHMENT = "stage_2_enrichment"
    STAGE_3_RESOLUTION = "stage_3_resolution"
    STAGE_4_CONTACTS = "stage_4_contacts"
    STAGE_5_VALIDATION = "stage_5_validation"
    STAGE_6_PUBLICATION = "stage_6_publication"
    STAGE_7_SERVING = "stage_7_serving"


ALL_STAGE_NAMES: tuple[str, ...] = tuple(stage.value for stage in StageName)

_STAGE_QUEUE_SLUGS: dict[str, str] = {
    StageName.STAGE_1_DISCOVERY.value: "stage-1-discovery",
    StageName.STAGE_2_ENRICHMENT.value: "stage-2-enrichment",
    StageName.STAGE_3_RESOLUTION.value: "stage-3-resolution",
    StageName.STAGE_4_CONTACTS.value: "stage-4-contacts",
    StageName.STAGE_5_VALIDATION.value: "stage-5-validation",
    StageName.STAGE_6_PUBLICATION.value: "stage-6-publication",
    StageName.STAGE_7_SERVING.value: "stage-7-serving",
}


def normalize_queue_prefix(prefix: str = "dex") -> str:
    """Normalize a Temporal task-queue prefix cleanly."""
    cleaned = prefix.strip().rstrip("-")
    return cleaned or "dex"


def master_task_queue(prefix: str = "dex") -> str:
    """Return the task queue name for the MasterPipelineWorkflow."""
    return f"{normalize_queue_prefix(prefix)}-master"


def freshness_task_queue(prefix: str = "dex") -> str:
    """Return the task queue name reserved for continuous freshness workflows."""
    return f"{normalize_queue_prefix(prefix)}-freshness"


def stage_task_queue(stage: str, prefix: str = "dex") -> str:
    """Return the dedicated task queue name for a processing stage."""
    slug = _STAGE_QUEUE_SLUGS.get(stage)
    if slug is None:
        raise ValueError(f"Unknown pipeline stage: {stage!r}")
    return f"{normalize_queue_prefix(prefix)}-{slug}"


@dataclass
class StageExecutionInput:
    """Input payload passed to an individual stage workflow and activity."""

    run_id: str
    stage: str
    tenant_id: str = "default"
    source_key: str | None = None
    country_scope: list[str] = field(default_factory=lambda: ["US", "MX"])
    dry_run: bool = True
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class StageExecutionResult:
    """Deterministic output returned by a stage activity and workflow."""

    run_id: str
    stage: str
    status: str
    records_processed: int = 0
    checkpoint_key: str | None = None
    idempotency_key: str | None = None
    message: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class MasterPipelineInput:
    """Top-level pipeline execution request for MasterPipelineWorkflow."""

    run_id: str
    tenant_id: str = "default"
    source_keys: list[str] = field(default_factory=list)
    country_scope: list[str] = field(default_factory=lambda: ["US", "MX"])
    stages_to_run: list[str] = field(default_factory=lambda: list(ALL_STAGE_NAMES))
    task_queue_prefix: str = "dex"
    dry_run: bool = True
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class MasterPipelineResult:
    """Aggregated result across all executed stages in MasterPipelineWorkflow."""

    run_id: str
    status: str
    stages_completed: list[str] = field(default_factory=list)
    stage_results: dict[str, StageExecutionResult] = field(default_factory=dict)
    total_records_processed: int = 0
