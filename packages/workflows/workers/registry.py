"""Dedicated Temporal worker role specifications mapping queues, workflows, and activities."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

from packages.agents.stage_1_discovery.google_maps.workflow import (
    GoogleMapsDiscoveryWorkflow,
    build_google_maps_execution_plan_activity,
    google_maps_task_queue,
    prepare_google_maps_state_tiles_activity,
    run_google_maps_business_deep_extraction_activity,
    run_google_maps_category_tiles_activity,
    run_google_maps_collection_activity,
)
from packages.agents.stage_1_discovery.open_directories.workflow import (
    OpenDirectoryDiscoveryWorkflow,
    open_directories_task_queue,
    run_open_directory_collection_activity,
)
from packages.workflows import (
    ALL_STAGE_NAMES,
    MasterPipelineWorkflow,
    Stage1DiscoveryWorkflow,
    Stage2EnrichmentWorkflow,
    Stage3ResolutionWorkflow,
    Stage4ContactsWorkflow,
    Stage5ValidationWorkflow,
    Stage6PublicationWorkflow,
    Stage7ServingWorkflow,
    StageName,
    master_task_queue,
    stage_task_queue,
)
from packages.workflows.activities import STAGE_ACTIVITY_MAP

STAGE_WORKFLOW_MAP: dict[str, type] = {
    StageName.STAGE_1_DISCOVERY.value: Stage1DiscoveryWorkflow,
    StageName.STAGE_2_ENRICHMENT.value: Stage2EnrichmentWorkflow,
    StageName.STAGE_3_RESOLUTION.value: Stage3ResolutionWorkflow,
    StageName.STAGE_4_CONTACTS.value: Stage4ContactsWorkflow,
    StageName.STAGE_5_VALIDATION.value: Stage5ValidationWorkflow,
    StageName.STAGE_6_PUBLICATION.value: Stage6PublicationWorkflow,
    StageName.STAGE_7_SERVING.value: Stage7ServingWorkflow,
}

_STAGE_INDEX_TO_ROLE: dict[str, str] = {
    stage: f"stage_{idx}" for idx, stage in enumerate(ALL_STAGE_NAMES, start=1)
}


@dataclass(frozen=True)
class WorkerSpec:
    """Binding of a logical worker role to one Temporal task queue."""

    role: str
    task_queue: str
    workflows: tuple[type, ...]
    activities: tuple[Callable[..., Any], ...]


def build_worker_specs(task_queue_prefix: str = "dex") -> dict[str, WorkerSpec]:
    """Return role-keyed WorkerSpecs for 'master' and 'stage_1'..'stage_7'."""
    specs: dict[str, WorkerSpec] = {
        "master": WorkerSpec(
            role="master",
            task_queue=master_task_queue(task_queue_prefix),
            workflows=(MasterPipelineWorkflow,),
            activities=(),
        )
    }

    for stage_name in ALL_STAGE_NAMES:
        role = _STAGE_INDEX_TO_ROLE[stage_name]
        wf_cls = STAGE_WORKFLOW_MAP[stage_name]
        act_fn = STAGE_ACTIVITY_MAP[stage_name]
        specs[role] = WorkerSpec(
            role=role,
            task_queue=stage_task_queue(stage_name, task_queue_prefix),
            workflows=(wf_cls,),
            activities=(act_fn,),
        )

    return specs


def build_stage1_channel_worker_specs(task_queue_prefix: str = "dex") -> dict[str, WorkerSpec]:
    """Return isolated Stage 1 source-channel WorkerSpecs for Google Maps & Open Directories."""
    return {
        "stage_1_google_maps": WorkerSpec(
            role="stage_1_google_maps",
            task_queue=google_maps_task_queue(task_queue_prefix),
            workflows=(GoogleMapsDiscoveryWorkflow,),
            activities=(
                run_google_maps_collection_activity,
                build_google_maps_execution_plan_activity,
                prepare_google_maps_state_tiles_activity,
                run_google_maps_category_tiles_activity,
                run_google_maps_business_deep_extraction_activity,
            ),
        ),
        "stage_1_open_directories": WorkerSpec(
            role="stage_1_open_directories",
            task_queue=open_directories_task_queue(task_queue_prefix),
            workflows=(OpenDirectoryDiscoveryWorkflow,),
            activities=(run_open_directory_collection_activity,),
        ),
    }


def resolve_worker_roles(
    roles: tuple[str, ...] | list[str] | None,
    *,
    task_queue_prefix: str = "dex",
) -> list[WorkerSpec]:
    """Expand requested worker role names (supporting 'all' or Stage 1 channel roles)."""
    stage_specs = build_worker_specs(task_queue_prefix=task_queue_prefix)
    channel_specs = build_stage1_channel_worker_specs(task_queue_prefix=task_queue_prefix)
    all_specs = {**stage_specs, **channel_specs}

    if not roles or "all" in roles:
        return list(stage_specs.values())

    resolved: list[WorkerSpec] = []
    seen: set[str] = set()
    for role in roles:
        cleaned = role.strip().lower()
        if cleaned == "all_with_stage1":
            for spec in all_specs.values():
                if spec.role not in seen:
                    seen.add(spec.role)
                    resolved.append(spec)
            continue
        if cleaned not in all_specs:
            valid = ", ".join(["all", "all_with_stage1", *all_specs.keys()])
            raise ValueError(f"Unknown worker role {role!r}. Expected one of: {valid}")
        if cleaned not in seen:
            seen.add(cleaned)
            resolved.append(all_specs[cleaned])
    return resolved
