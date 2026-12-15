"""Stage 1 Temporal workflow interface: Multi-Source Business Discovery."""

from __future__ import annotations

from typing import Any

from temporalio import workflow
from temporalio.common import WorkflowIDReusePolicy

from packages.workflows._base import run_stage_workflow_body
from packages.workflows.contracts import (
    StageExecutionInput,
    StageExecutionResult,
    StageName,
)
from packages.workflows.logging import log_workflow_event
from packages.workflows.policies import (
    build_child_workflow_retry_policy,
    get_stage_timeout_policy,
)


def _extract_queue_prefix() -> str:
    """Derive task queue prefix cleanly from current worker queue name (<prefix>-stage-1-discovery)."""
    suffix = "-stage-1-discovery"
    tq = workflow.info().task_queue
    if tq.endswith(suffix):
        return tq[: -len(suffix)] or "dex"
    return "dex"


@workflow.defn(name=StageName.STAGE_1_DISCOVERY.value)
class Stage1DiscoveryWorkflow:
    """Orchestrates Stage 1 multi-source discovery, delegating Google Maps runs end-to-end."""

    @workflow.run
    async def run(self, payload: StageExecutionInput) -> StageExecutionResult:
        if payload.dry_run:
            return await run_stage_workflow_body(
                payload,
                stage=StageName.STAGE_1_DISCOVERY,
                stage_label="Stage 1 Multi-Source Discovery",
            )

        meta: dict[str, Any] = dict(payload.metadata or {})
        raw_sources = meta.get("source_keys")
        source_keys = (
            [str(s) for s in raw_sources]
            if isinstance(raw_sources, list) and raw_sources
            else ([payload.source_key] if payload.source_key else ["google_maps_places"])
        )
        run_google_maps = any(
            sk in {"google_maps", "google_maps_places"} for sk in source_keys
        )
        if not run_google_maps:
            return await run_stage_workflow_body(
                payload,
                stage=StageName.STAGE_1_DISCOVERY,
                stage_label="Stage 1 Multi-Source Discovery",
            )

        from packages.agents.stage_1_discovery.google_maps.workflow import (
            GOOGLE_MAPS_WORKFLOW_NAME,
            GoogleMapsWorkflowInput,
            GoogleMapsWorkflowOutput,
            google_maps_task_queue,
        )

        prefix = str(meta.get("task_queue_prefix") or _extract_queue_prefix())
        timeouts = get_stage_timeout_policy(StageName.STAGE_1_DISCOVERY.value)

        log_workflow_event(
            "Stage 1 delegating live execution to GoogleMapsDiscoveryWorkflow",
            stage=StageName.STAGE_1_DISCOVERY.value,
            run_id=payload.run_id,
            queue_prefix=prefix,
        )

        gm_input = GoogleMapsWorkflowInput(
            run_id=payload.run_id,
            source_key=str(meta.get("source_key") or "google_maps_places"),
            mode=str(meta.get("mode") or "fixture"),
            orchestrated=bool(meta.get("orchestrated", True)),
            country_sequence=list(meta.get("country_sequence") or payload.country_scope or ["US", "MX"]),
            state_codes_by_country=dict(meta.get("state_codes_by_country") or {}),
            category_ids=list(meta.get("category_ids") or []),
            include_subcategories=bool(meta.get("include_subcategories", True)),
            max_subcategories_per_category=meta.get("max_subcategories_per_category"),
            cell_step_km=float(meta.get("cell_step_km", 120.0)),
            max_grid_axis=int(meta.get("max_grid_axis", 8)),
            max_tile_concurrency=int(meta.get("max_tile_concurrency", 3)),
            max_task_retries=int(meta.get("max_task_retries", 2)),
            page_size=int(meta.get("page_size", 20)),
            max_pages=int(meta.get("max_pages", 5)),
            result_threshold=meta.get("result_threshold"),
            max_subdivision_depth=meta.get("max_subdivision_depth"),
            taxonomy_version_id=meta.get("taxonomy_version_id"),
            taxonomy_path_override=meta.get("taxonomy_path_override"),
            raw_root_override=meta.get("raw_root_override"),
            strict_fixture_category=bool(meta.get("strict_fixture_category", True)),
            collect_deep_details=bool(meta.get("collect_deep_details", True)),
            max_review_pages=int(meta.get("max_review_pages", 10)),
            max_businesses=meta.get("max_businesses"),
            max_businesses_per_category=meta.get("max_businesses_per_category"),
            enable_playwright_fallback=bool(meta.get("enable_playwright_fallback", True)),
            write_csv=bool(meta.get("write_csv", True)),
        )

        gm_out: GoogleMapsWorkflowOutput = await workflow.execute_child_workflow(
            GOOGLE_MAPS_WORKFLOW_NAME,
            gm_input,
            id=f"{payload.run_id}-google-maps",
            task_queue=google_maps_task_queue(prefix),
            result_type=GoogleMapsWorkflowOutput,
            execution_timeout=timeouts.workflow_execution_timeout,
            retry_policy=build_child_workflow_retry_policy(),
            id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY,
        )

        return StageExecutionResult(
            run_id=payload.run_id,
            stage=StageName.STAGE_1_DISCOVERY.value,
            status="completed" if gm_out.completed else "stopped",
            records_processed=gm_out.records_inserted,
            checkpoint_key=gm_out.job_key,
            idempotency_key=f"stage_1:{payload.run_id}:{gm_input.source_key}",
            message=(
                f"Stage 1 Google Maps run processed {gm_out.records_inserted} records "
                f"across {len(gm_out.states_completed)} completed states"
            ),
            metadata={
                "states_completed": gm_out.states_completed,
                "categories_completed": gm_out.categories_completed,
                "businesses_with_details": gm_out.businesses_with_details,
                "reviews_collected": gm_out.reviews_collected,
                "services_collected": gm_out.services_collected,
                "photos_indexed": gm_out.photos_indexed,
                "csv_rows_written": getattr(gm_out, "csv_rows_written", 0),
                "failed_tasks": gm_out.failed_tasks,
                "limit_reached_tasks": gm_out.limit_reached_tasks,
            },
        )
