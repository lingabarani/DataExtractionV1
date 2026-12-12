"""Independent Temporal workflow and activity for Source B – Open Directories."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta

from temporalio import activity, workflow

from packages.workflows.contracts import StageName, normalize_queue_prefix
from packages.workflows.logging import log_workflow_event
from packages.workflows.policies import build_stage_retry_policy, get_stage_timeout_policy

OPEN_DIRECTORY_WORKFLOW_NAME = "stage_1_open_directory_discovery"
OPEN_DIRECTORY_ACTIVITY_NAME = "stage_1_open_directory_collect"


def open_directories_task_queue(prefix: str = "dex") -> str:
    """Dedicated Temporal task queue for independent Open Directory execution."""
    return f"{normalize_queue_prefix(prefix)}-stage-1-open-directories"


@dataclass
class OpenDirectoryWorkflowInput:
    """Deterministic Temporal payload for OpenDirectoryDiscoveryWorkflow."""

    run_id: str
    source_key: str
    keyword: str = ""
    country_code: str = "US"
    state_code: str | None = None
    page_size: int = 25
    max_pages: int = 5
    mode: str = "fixture"
    cursor_token: str | None = None
    raw_root_override: str | None = None


@dataclass
class OpenDirectoryWorkflowOutput:
    """Result summary emitted by OpenDirectoryDiscoveryWorkflow."""

    source_key: str
    run_id: str
    job_key: str
    pages_fetched: int
    records_inserted: int
    duplicates_skipped: int
    completed: bool
    resume_cursor: str | None = None
    artifact_uris: list[str] = field(default_factory=list)


@activity.defn(name=OPEN_DIRECTORY_ACTIVITY_NAME)
async def run_open_directory_collection_activity(
    payload: OpenDirectoryWorkflowInput,
) -> OpenDirectoryWorkflowOutput:
    """Temporal activity executing checkpointed Open Directory collection."""
    from pathlib import Path

    from packages.agents.stage_1_discovery.base_connector import (
        CollectionMode,
        DiscoverySearchQuery,
        GeoSearchArea,
    )
    from packages.agents.stage_1_discovery.bootstrap import register_builtin_stage1_connectors
    from packages.agents.stage_1_discovery.open_directories.checkpoint import (
        execute_open_directory_collection,
    )
    from packages.agents.stage_1_discovery.open_directories.storage import OpenDirectoryRawStore
    from packages.agents.stage_1_discovery.source_registry import get_global_source_registry
    from packages.core.config import get_settings
    from packages.database.session import session_scope
    from packages.workflows.activities.base import heartbeat_progress

    settings = get_settings()
    registry = get_global_source_registry()
    register_builtin_stage1_connectors(registry)

    raw_store = OpenDirectoryRawStore(
        raw_root=Path(payload.raw_root_override) if payload.raw_root_override else None
    )
    query = DiscoverySearchQuery(
        keyword=payload.keyword,
        area=GeoSearchArea(
            country_code=payload.country_code,
            state_code=payload.state_code,
        ),
        cursor_token=payload.cursor_token,
        page_size=payload.page_size,
        max_pages=payload.max_pages,
        mode=CollectionMode(payload.mode),
        run_id=payload.run_id,
    )

    attempt = activity.info().attempt if activity.in_activity() else 1
    with session_scope(settings) as session:
        summary = await execute_open_directory_collection(
            session,
            registry=registry,
            source_key=payload.source_key,
            query=query,
            settings=settings,
            raw_store=raw_store,
            attempts=attempt,
            heartbeat_cb=heartbeat_progress,
        )

    return OpenDirectoryWorkflowOutput(
        source_key=summary.source_key,
        run_id=summary.run_id,
        job_key=summary.job_key,
        pages_fetched=summary.pages_fetched,
        records_inserted=summary.records_inserted,
        duplicates_skipped=summary.duplicates_skipped,
        completed=summary.completed,
        resume_cursor=summary.resume_cursor,
        artifact_uris=list(summary.artifact_uris),
    )


@workflow.defn(name=OPEN_DIRECTORY_WORKFLOW_NAME)
class OpenDirectoryDiscoveryWorkflow:
    """Isolated Temporal workflow for Source B (Open Directories) execution."""

    @workflow.run
    async def run(self, payload: OpenDirectoryWorkflowInput) -> OpenDirectoryWorkflowOutput:
        timeouts = get_stage_timeout_policy(StageName.STAGE_1_DISCOVERY.value)
        log_workflow_event(
            "Starting Open Directory discovery workflow",
            stage=StageName.STAGE_1_DISCOVERY.value,
            run_id=payload.run_id,
            source_key=payload.source_key,
            country_code=payload.country_code,
        )
        result: OpenDirectoryWorkflowOutput = await workflow.execute_activity(
            OPEN_DIRECTORY_ACTIVITY_NAME,
            payload,
            result_type=OpenDirectoryWorkflowOutput,
            start_to_close_timeout=timeouts.start_to_close_timeout,
            schedule_to_close_timeout=timeouts.schedule_to_close_timeout,
            heartbeat_timeout=timedelta(seconds=30),
            retry_policy=build_stage_retry_policy(),
        )
        log_workflow_event(
            "Completed Open Directory discovery workflow",
            stage=StageName.STAGE_1_DISCOVERY.value,
            run_id=payload.run_id,
            source_key=payload.source_key,
            records_inserted=result.records_inserted,
            completed=result.completed,
        )
        return result
