"""Independent Temporal workflow and activities for Source A – Google Maps."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from temporalio import activity, workflow

from packages.workflows.contracts import StageName, normalize_queue_prefix
from packages.workflows.logging import log_workflow_event
from packages.workflows.policies import build_stage_retry_policy, get_stage_timeout_policy

GOOGLE_MAPS_WORKFLOW_NAME = "stage_1_google_maps_discovery"
GOOGLE_MAPS_ACTIVITY_NAME = "stage_1_google_maps_collect"
GOOGLE_MAPS_PLAN_ACTIVITY_NAME = "stage_1_google_maps_build_plan"
GOOGLE_MAPS_PREPARE_TILES_ACTIVITY_NAME = "stage_1_google_maps_prepare_tiles"
GOOGLE_MAPS_RUN_CATEGORY_ACTIVITY_NAME = "stage_1_google_maps_run_category"
GOOGLE_MAPS_DEEP_EXTRACT_ACTIVITY_NAME = "stage_1_google_maps_deep_extract"


def google_maps_task_queue(prefix: str = "dex") -> str:
    """Dedicated Temporal task queue for independent Google Maps discovery execution."""
    return f"{normalize_queue_prefix(prefix)}-stage-1-google-maps"


@dataclass
class GoogleMapsWorkflowInput:
    """Deterministic Temporal payload for GoogleMapsDiscoveryWorkflow (single-slice or orchestrated)."""

    run_id: str
    source_key: str = "google_maps_places"
    keyword: str = ""
    category: str | None = None
    country_code: str = "US"
    state_code: str | None = None
    city: str | None = None
    tile_id: str | None = None
    page_size: int = 10
    max_pages: int = 5
    mode: str = "fixture"
    cursor_token: str | None = None
    raw_root_override: str | None = None
    # Orchestrated Country -> State -> Category workflow parameters
    orchestrated: bool = False
    country_sequence: list[str] = field(default_factory=lambda: ["US", "MX"])
    state_codes_by_country: dict[str, list[str]] = field(default_factory=dict)
    category_ids: list[str] = field(default_factory=list)
    include_subcategories: bool = True
    max_subcategories_per_category: int | None = None
    cell_step_km: float = 120.0
    max_grid_axis: int = 8
    max_tile_concurrency: int = 3
    max_task_retries: int = 2
    result_threshold: int | None = None
    max_subdivision_depth: int | None = None
    taxonomy_path_override: str | None = None
    strict_fixture_category: bool = True
    collect_deep_details: bool = True
    max_review_pages: int = 10
    taxonomy_version_id: str | None = None
    max_businesses: int | None = None
    max_businesses_per_category: int | None = None
    enable_playwright_fallback: bool = True
    write_csv: bool = True


@dataclass
class GoogleMapsWorkflowOutput:
    """Result summary emitted by GoogleMapsDiscoveryWorkflow."""

    source_key: str
    run_id: str
    job_key: str
    pages_fetched: int
    records_inserted: int
    duplicates_skipped: int
    completed: bool
    resume_cursor: str | None = None
    artifact_uris: list[str] = field(default_factory=list)
    states_completed: list[str] = field(default_factory=list)
    categories_completed: int = 0
    zero_result_tasks: int = 0
    failed_tasks: int = 0
    limit_reached_tasks: int = 0
    stopped_early: bool = False
    businesses_with_details: int = 0
    reviews_collected: int = 0
    services_collected: int = 0
    photos_indexed: int = 0
    businesses_discovered: int = 0
    csv_rows_written: int = 0


@dataclass
class GoogleMapsPlanInput:
    """Activity payload to resolve ordered countries, states, and approved taxonomy categories."""

    run_id: str
    country_sequence: list[str]
    state_codes_by_country: dict[str, list[str]]
    category_ids: list[str]
    include_subcategories: bool
    taxonomy_path_override: str | None = None
    taxonomy_version_id: str | None = None


@dataclass
class GoogleMapsPlanOutput:
    """Deterministic execution matrix of (country, state_codes, category_ids)."""

    country_states: list[tuple[str, list[str]]]
    category_ids_by_country: dict[str, list[str]]
    taxonomy_version_id: str | None = None


@dataclass
class PrepareStateTilesInput:
    """Activity payload to generate and persist internal tiles for one state."""

    run_id: str
    country_code: str
    state_code: str
    cell_step_km: float = 120.0
    max_grid_axis: int = 8


@dataclass
class RunCategoryTilesInput:
    """Activity payload executing one Main Category across all internal state tiles."""

    run_id: str
    source_key: str
    country_code: str
    state_code: str
    category_id: str
    mode: str = "fixture"
    include_subcategories: bool = True
    max_subcategories_per_category: int | None = None
    cell_step_km: float = 120.0
    max_grid_axis: int = 8
    max_tile_concurrency: int = 3
    max_task_retries: int = 2
    result_threshold: int | None = None
    max_subdivision_depth: int | None = None
    page_size: int = 20
    max_pages_per_task: int = 5
    raw_root_override: str | None = None
    taxonomy_path_override: str | None = None
    strict_fixture_category: bool = True
    collect_deep_details: bool = True
    max_review_pages: int = 10
    taxonomy_version_id: str | None = None
    max_businesses: int | None = None
    max_businesses_per_category: int | None = None
    enable_playwright_fallback: bool = True
    write_csv: bool = True


@dataclass
class RunCategoryTilesOutput:
    """Serialized category completion summary returned to GoogleMapsDiscoveryWorkflow."""

    country_code: str
    state_code: str
    category_id: str
    total_tasks: int
    completed_tasks: int
    zero_result_tasks: int
    failed_tasks: int
    skipped_resumed_tasks: int
    businesses_discovered: int
    raw_observations_inserted: int
    limit_reached_tasks: int = 0
    businesses_with_details: int = 0
    reviews_collected: int = 0
    services_collected: int = 0
    photos_indexed: int = 0
    csv_rows_written: int = 0


@dataclass
class DeepBusinessExtractionInput:
    """Activity payload to run standalone idempotent deep extraction for one business."""

    discovered_business_id: str
    mode: str = "fixture"
    max_review_pages: int = 10
    raw_root_override: str | None = None


@dataclass
class DeepBusinessExtractionOutput:
    """Serialized per-business deep extraction result."""

    discovered_business_id: str
    place_id: str
    detail_status: str
    completeness_percent: float
    reviews_inserted: int
    reviews_total: int
    services_count: int
    photos_count: int
    blocked: bool = False
    failed: bool = False


@activity.defn(name=GOOGLE_MAPS_ACTIVITY_NAME)
async def run_google_maps_collection_activity(
    payload: GoogleMapsWorkflowInput,
) -> GoogleMapsWorkflowOutput:
    """Temporal activity executing a single checkpointed Google Maps collection slice."""
    from pathlib import Path

    from packages.agents.stage_1_discovery.base_connector import (
        CollectionMode,
        DiscoverySearchQuery,
        GeoSearchArea,
    )
    from packages.agents.stage_1_discovery.google_maps.checkpoint import (
        execute_google_maps_collection,
    )
    from packages.agents.stage_1_discovery.google_maps.connector import (
        GOOGLE_MAPS_METADATA,
        GoogleMapsConnector,
    )
    from packages.agents.stage_1_discovery.google_maps.storage import GoogleMapsRawStore
    from packages.agents.stage_1_discovery.source_registry import get_global_source_registry
    from packages.core.config import get_settings
    from packages.database.session import session_scope
    from packages.workflows.activities.base import heartbeat_progress

    settings = get_settings()
    registry = get_global_source_registry()
    if registry.get_entry(payload.source_key) is None:
        registry.register_connector(GOOGLE_MAPS_METADATA, GoogleMapsConnector)

    raw_store = GoogleMapsRawStore(
        raw_root=Path(payload.raw_root_override) if payload.raw_root_override else None
    )
    query = DiscoverySearchQuery(
        keyword=payload.keyword,
        category=payload.category,
        area=GeoSearchArea(
            country_code=payload.country_code,
            state_code=payload.state_code,
            city=payload.city,
            tile_id=payload.tile_id,
        ),
        cursor_token=payload.cursor_token,
        page_size=payload.page_size,
        max_pages=payload.max_pages,
        mode=CollectionMode(payload.mode),
        run_id=payload.run_id,
    )

    attempt = activity.info().attempt if activity.in_activity() else 1
    with session_scope(settings) as session:
        summary = await execute_google_maps_collection(
            session,
            registry=registry,
            query=query,
            settings=settings,
            raw_store=raw_store,
            source_key=payload.source_key,
            attempts=attempt,
            heartbeat_cb=heartbeat_progress,
        )

    return GoogleMapsWorkflowOutput(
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


@activity.defn(name=GOOGLE_MAPS_PLAN_ACTIVITY_NAME)
async def build_google_maps_execution_plan_activity(
    payload: GoogleMapsPlanInput,
) -> GoogleMapsPlanOutput:
    """Import active taxonomy CSV if needed and return Country->State & Category matrix."""
    from pathlib import Path

    from packages.agents.stage_1_discovery.google_maps.geography import (
        list_states_for_country,
        resolve_state_boundary,
    )
    from packages.agents.stage_1_discovery.google_maps.taxonomy import (
        DEFAULT_TAXONOMY_CSV_PATH,
        build_category_execution_plan,
        import_taxonomy_file,
    )
    from packages.core.config import get_settings
    from packages.database.repositories import GoogleMapsStage1Repository
    from packages.database.session import session_scope

    settings = get_settings()
    tax_path = (
        Path(payload.taxonomy_path_override)
        if payload.taxonomy_path_override
        else DEFAULT_TAXONOMY_CSV_PATH
    )

    with session_scope(settings) as session:
        repo = GoogleMapsStage1Repository(session)
        ver = None
        if payload.taxonomy_version_id:
            from uuid import UUID

            ver = repo.get_taxonomy_version(UUID(payload.taxonomy_version_id))
        if ver is None:
            if repo.get_active_taxonomy_version() is None:
                import_taxonomy_file(session, source_path=tax_path)
                session.flush()
            ver = repo.get_active_taxonomy_version()
        assert ver is not None

        country_states: list[tuple[str, list[str]]] = []
        cats_by_country: dict[str, list[str]] = {}
        for country in payload.country_sequence:
            cc = country.strip().upper()
            if payload.state_codes_by_country and cc in payload.state_codes_by_country:
                states = [
                    resolve_state_boundary(cc, sc).state_code
                    for sc in payload.state_codes_by_country[cc]
                ]
            else:
                states = [s.state_code for s in list_states_for_country(cc)]
            country_states.append((cc, states))

            entries = repo.list_active_entries_for_country(
                version_id=ver.id,
                country_code=cc,
                category_ids=payload.category_ids or None,
            )
            groups = build_category_execution_plan(
                entries,
                country_code=cc,
                include_subcategories=payload.include_subcategories,
            )
            cats_by_country[cc] = [g.category_id for g in groups]

    return GoogleMapsPlanOutput(
        country_states=country_states,
        category_ids_by_country=cats_by_country,
        taxonomy_version_id=str(ver.id),
    )


@activity.defn(name=GOOGLE_MAPS_PREPARE_TILES_ACTIVITY_NAME)
async def prepare_google_maps_state_tiles_activity(payload: PrepareStateTilesInput) -> int:
    """Resolve state boundary, generate deterministic tiles, validate coverage, and persist."""
    from packages.agents.stage_1_discovery.google_maps.geography import (
        prepare_and_persist_state_tiles,
    )
    from packages.core.config import get_settings
    from packages.database.session import session_scope

    settings = get_settings()
    with session_scope(settings) as session:
        persisted = prepare_and_persist_state_tiles(
            session,
            country_code=payload.country_code,
            state_code=payload.state_code,
            cell_step_km=payload.cell_step_km,
            max_grid_axis=payload.max_grid_axis,
        )
        return len(persisted)


@activity.defn(name=GOOGLE_MAPS_RUN_CATEGORY_ACTIVITY_NAME)
async def run_google_maps_category_tiles_activity(
    payload: RunCategoryTilesInput,
) -> RunCategoryTilesOutput:
    """Execute one approved Main Category across all prepared internal tiles of a state."""
    from pathlib import Path

    from packages.agents.stage_1_discovery.base_connector import CollectionMode
    from packages.agents.stage_1_discovery.google_maps.connector import (
        GOOGLE_MAPS_METADATA,
        GoogleMapsConnector,
    )
    from packages.agents.stage_1_discovery.google_maps.geography import (
        load_persisted_state_tiles,
        resolve_state_boundary,
    )
    from packages.agents.stage_1_discovery.google_maps.orchestrator import (
        execute_category_across_tiles,
    )
    from packages.agents.stage_1_discovery.google_maps.storage import GoogleMapsRawStore
    from packages.agents.stage_1_discovery.google_maps.taxonomy import (
        DEFAULT_TAXONOMY_CSV_PATH,
        build_category_execution_plan,
        import_taxonomy_file,
    )
    from packages.agents.stage_1_discovery.source_registry import get_global_source_registry
    from packages.core.config import get_settings
    from packages.database.repositories import GoogleMapsStage1Repository
    from packages.database.session import session_scope
    from packages.workflows.activities.base import heartbeat_progress

    settings = get_settings()
    registry = get_global_source_registry()
    if registry.get_entry(payload.source_key) is None:
        registry.register_connector(GOOGLE_MAPS_METADATA, GoogleMapsConnector)

    raw_store = GoogleMapsRawStore(
        raw_root=Path(payload.raw_root_override) if payload.raw_root_override else None
    )
    tax_path = (
        Path(payload.taxonomy_path_override)
        if payload.taxonomy_path_override
        else DEFAULT_TAXONOMY_CSV_PATH
    )
    mode = CollectionMode(payload.mode)
    spec = resolve_state_boundary(payload.country_code, payload.state_code)

    with session_scope(settings) as session:
        source_def, _policy, connector = registry.authorize_execution(
            session,
            payload.source_key,
            mode=mode,
            country_code=payload.country_code,
            settings=settings,
        )
        repo = GoogleMapsStage1Repository(session)
        ver = None
        if payload.taxonomy_version_id:
            from uuid import UUID

            ver = repo.get_taxonomy_version(UUID(payload.taxonomy_version_id))
        if ver is None:
            if repo.get_active_taxonomy_version() is None:
                import_taxonomy_file(session, source_path=tax_path)
                session.flush()
            ver = repo.get_active_taxonomy_version()
        assert ver is not None

        entries = repo.list_active_entries_for_country(
            version_id=ver.id,
            country_code=payload.country_code,
            category_ids=[payload.category_id],
        )
        groups = build_category_execution_plan(
            entries,
            country_code=payload.country_code,
            include_subcategories=payload.include_subcategories,
            max_subcategories_per_category=payload.max_subcategories_per_category,
        )
        tiles = load_persisted_state_tiles(
            session,
            country_code=payload.country_code,
            state_code=payload.state_code,
            cell_step_km=payload.cell_step_km,
            max_grid_axis=payload.max_grid_axis,
        )
        try:
            outcome = await execute_category_across_tiles(
                session,
                run_id=payload.run_id,
                source_id=source_def.id,
                source_key=payload.source_key,
                connector=connector,  # type: ignore[arg-type]
                settings=settings,
                raw_store=raw_store,
                country_code=payload.country_code,
                state_code=payload.state_code,
                state_name=spec.state_name,
                category_group=groups[0],
                tiles=tiles,
                mode=mode,
                page_size=payload.page_size,
                max_pages_per_task=payload.max_pages_per_task,
                max_tile_concurrency=payload.max_tile_concurrency,
                max_task_retries=payload.max_task_retries,
                result_threshold=payload.result_threshold,
                max_subdivision_depth=payload.max_subdivision_depth,
                strict_fixture_category=payload.strict_fixture_category,
                collect_deep_details=payload.collect_deep_details,
                max_review_pages=payload.max_review_pages,
                taxonomy_version_id=ver.id,
                max_businesses=payload.max_businesses,
                enable_playwright_fallback=payload.enable_playwright_fallback,
                write_csv=payload.write_csv,
                heartbeat_cb=heartbeat_progress,
            )
        finally:
            await connector.close()

    return RunCategoryTilesOutput(
        country_code=outcome.country_code,
        state_code=outcome.state_code,
        category_id=outcome.category_id,
        total_tasks=outcome.total_tasks,
        completed_tasks=outcome.completed_tasks,
        zero_result_tasks=outcome.zero_result_tasks,
        failed_tasks=outcome.failed_tasks,
        skipped_resumed_tasks=outcome.skipped_resumed_tasks,
        businesses_discovered=outcome.businesses_discovered,
        raw_observations_inserted=outcome.raw_observations_inserted,
        limit_reached_tasks=outcome.limit_reached_tasks,
        businesses_with_details=outcome.businesses_with_details,
        reviews_collected=outcome.reviews_collected,
        services_collected=outcome.services_collected,
        photos_indexed=outcome.photos_indexed,
        csv_rows_written=getattr(outcome, "csv_rows_written", 0),
    )


@activity.defn(name=GOOGLE_MAPS_DEEP_EXTRACT_ACTIVITY_NAME)
async def run_google_maps_business_deep_extraction_activity(
    payload: DeepBusinessExtractionInput,
) -> DeepBusinessExtractionOutput:
    """Temporal activity running deep details, reviews pagination, services, and media extraction."""
    from pathlib import Path
    from uuid import UUID

    from packages.agents.stage_1_discovery.base_connector import CollectionMode
    from packages.agents.stage_1_discovery.google_maps.connector import GoogleMapsConnector
    from packages.agents.stage_1_discovery.google_maps.deep_extractor import (
        enrich_discovered_business_deep,
    )
    from packages.agents.stage_1_discovery.google_maps.storage import GoogleMapsRawStore
    from packages.core.config import get_settings
    from packages.database.models import GoogleMapsDiscoveredBusiness
    from packages.database.session import session_scope

    settings = get_settings()
    connector = GoogleMapsConnector()
    raw_store = GoogleMapsRawStore(
        raw_root=Path(payload.raw_root_override) if payload.raw_root_override else None
    )
    mode = CollectionMode(payload.mode)

    try:
        with session_scope(settings) as session:
            biz = session.get(GoogleMapsDiscoveredBusiness, UUID(payload.discovered_business_id))
            if biz is None:
                return DeepBusinessExtractionOutput(
                    discovered_business_id=payload.discovered_business_id,
                    place_id="unknown",
                    detail_status="failed",
                    completeness_percent=0.0,
                    reviews_inserted=0,
                    reviews_total=0,
                    services_count=0,
                    photos_count=0,
                    failed=True,
                )
            out = await enrich_discovered_business_deep(
                session,
                business=biz,
                connector=connector,
                raw_store=raw_store,
                settings=settings,
                mode=mode,
                max_review_pages=payload.max_review_pages,
            )
            return DeepBusinessExtractionOutput(
                discovered_business_id=str(out.discovered_business_id),
                place_id=out.place_id,
                detail_status=out.detail_status,
                completeness_percent=out.completeness_percent,
                reviews_inserted=out.reviews_inserted,
                reviews_total=out.reviews_total,
                services_count=out.services_count,
                photos_count=out.photos_count,
                blocked=out.blocked,
                failed=out.failed,
            )
    finally:
        await connector.close()


@workflow.defn(name=GOOGLE_MAPS_WORKFLOW_NAME)
class GoogleMapsDiscoveryWorkflow:
    """Isolated Temporal workflow for Source A (single-slice or full Country->State->Category)."""

    def __init__(self) -> None:
        self._stop_requested: bool = False
        self._current_country: str | None = None
        self._current_state: str | None = None
        self._current_category: str | None = None
        self._states_completed: list[str] = []
        self._categories_completed: int = 0
        self._records_inserted: int = 0
        self._zero_result_tasks: int = 0
        self._failed_tasks: int = 0
        self._limit_reached_tasks: int = 0
        self._businesses_with_details: int = 0
        self._reviews_collected: int = 0
        self._services_collected: int = 0
        self._photos_indexed: int = 0
        self._businesses_discovered: int = 0
        self._csv_rows_written: int = 0

    @workflow.signal
    def request_stop(self) -> None:
        """Gracefully halt before starting the next category or state."""
        self._stop_requested = True
        log_workflow_event(
            "Stop requested on Google Maps discovery workflow",
            country=self._current_country,
            state=self._current_state,
            category=self._current_category,
        )

    @workflow.query
    def get_progress(self) -> dict[str, Any]:
        """Expose current Country / State / Category progression to observers."""
        return {
            "current_country": self._current_country,
            "current_state": self._current_state,
            "current_category": self._current_category,
            "states_completed": list(self._states_completed),
            "categories_completed": self._categories_completed,
            "records_inserted": self._records_inserted,
            "zero_result_tasks": self._zero_result_tasks,
            "failed_tasks": self._failed_tasks,
            "limit_reached_tasks": self._limit_reached_tasks,
            "businesses_with_details": self._businesses_with_details,
            "reviews_collected": self._reviews_collected,
            "services_collected": self._services_collected,
            "photos_indexed": self._photos_indexed,
            "businesses_discovered": self._businesses_discovered,
            "csv_rows_written": self._csv_rows_written,
            "stop_requested": self._stop_requested,
        }

    @workflow.run
    async def run(self, payload: GoogleMapsWorkflowInput) -> GoogleMapsWorkflowOutput:
        timeouts = get_stage_timeout_policy(StageName.STAGE_1_DISCOVERY.value)

        if not payload.orchestrated:
            log_workflow_event(
                "Starting Google Maps discovery workflow",
                stage=StageName.STAGE_1_DISCOVERY.value,
                run_id=payload.run_id,
                source_key=payload.source_key,
                country_code=payload.country_code,
            )
            result: GoogleMapsWorkflowOutput = await workflow.execute_activity(
                GOOGLE_MAPS_ACTIVITY_NAME,
                payload,
                result_type=GoogleMapsWorkflowOutput,
                start_to_close_timeout=timeouts.start_to_close_timeout,
                schedule_to_close_timeout=timeouts.schedule_to_close_timeout,
                heartbeat_timeout=timedelta(seconds=30),
                retry_policy=build_stage_retry_policy(),
            )
            log_workflow_event(
                "Completed Google Maps discovery workflow",
                stage=StageName.STAGE_1_DISCOVERY.value,
                run_id=payload.run_id,
                records_inserted=result.records_inserted,
                completed=result.completed,
            )
            return result

        # Orchestrated Country -> Sequential State -> Prepare Tiles -> Sequential Category workflow
        log_workflow_event(
            "Starting orchestrated Google Maps discovery workflow",
            stage=StageName.STAGE_1_DISCOVERY.value,
            run_id=payload.run_id,
            countries=",".join(payload.country_sequence),
        )
        plan: GoogleMapsPlanOutput = await workflow.execute_activity(
            GOOGLE_MAPS_PLAN_ACTIVITY_NAME,
            GoogleMapsPlanInput(
                run_id=payload.run_id,
                country_sequence=list(payload.country_sequence),
                state_codes_by_country=dict(payload.state_codes_by_country),
                category_ids=list(payload.category_ids),
                include_subcategories=payload.include_subcategories,
                taxonomy_path_override=payload.taxonomy_path_override,
                taxonomy_version_id=payload.taxonomy_version_id,
            ),
            result_type=GoogleMapsPlanOutput,
            start_to_close_timeout=timedelta(seconds=120),
            retry_policy=build_stage_retry_policy(),
        )

        total_pages = 0
        for country_code, state_codes in plan.country_states:
            if self._stop_requested or (
                payload.max_businesses is not None
                and self._businesses_discovered >= payload.max_businesses
            ):
                break
            self._current_country = country_code
            cat_ids = plan.category_ids_by_country.get(country_code, [])

            for state_code in state_codes:
                if self._stop_requested or (
                    payload.max_businesses is not None
                    and self._businesses_discovered >= payload.max_businesses
                ):
                    break
                self._current_state = state_code
                self._current_category = None

                await workflow.execute_activity(
                    GOOGLE_MAPS_PREPARE_TILES_ACTIVITY_NAME,
                    PrepareStateTilesInput(
                        run_id=payload.run_id,
                        country_code=country_code,
                        state_code=state_code,
                        cell_step_km=payload.cell_step_km,
                        max_grid_axis=payload.max_grid_axis,
                    ),
                    result_type=int,
                    start_to_close_timeout=timedelta(seconds=120),
                    retry_policy=build_stage_retry_policy(),
                )

                for cat_id in cat_ids:
                    if self._stop_requested or (
                        payload.max_businesses is not None
                        and self._businesses_discovered >= payload.max_businesses
                    ):
                        break
                    self._current_category = cat_id
                    remaining_budget = (
                        max(0, payload.max_businesses - self._businesses_discovered)
                        if payload.max_businesses is not None
                        else None
                    )
                    if payload.max_businesses_per_category is not None:
                        cat_cap = max(0, int(payload.max_businesses_per_category))
                        remaining_budget = (
                            cat_cap
                            if remaining_budget is None
                            else min(remaining_budget, cat_cap)
                        )

                    cat_out: RunCategoryTilesOutput = await workflow.execute_activity(
                        GOOGLE_MAPS_RUN_CATEGORY_ACTIVITY_NAME,
                        RunCategoryTilesInput(
                            run_id=payload.run_id,
                            source_key=payload.source_key,
                            country_code=country_code,
                            state_code=state_code,
                            category_id=cat_id,
                            mode=payload.mode,
                            include_subcategories=payload.include_subcategories,
                            max_subcategories_per_category=payload.max_subcategories_per_category,
                            cell_step_km=payload.cell_step_km,
                            max_grid_axis=payload.max_grid_axis,
                            max_tile_concurrency=payload.max_tile_concurrency,
                            max_task_retries=payload.max_task_retries,
                            result_threshold=payload.result_threshold,
                            max_subdivision_depth=payload.max_subdivision_depth,
                            page_size=payload.page_size,
                            max_pages_per_task=payload.max_pages,
                            raw_root_override=payload.raw_root_override,
                            taxonomy_path_override=payload.taxonomy_path_override,
                            strict_fixture_category=payload.strict_fixture_category,
                            collect_deep_details=payload.collect_deep_details,
                            max_review_pages=payload.max_review_pages,
                            taxonomy_version_id=plan.taxonomy_version_id,
                            max_businesses=remaining_budget,
                            enable_playwright_fallback=payload.enable_playwright_fallback,
                            write_csv=payload.write_csv,
                        ),
                        result_type=RunCategoryTilesOutput,
                        start_to_close_timeout=timeouts.start_to_close_timeout,
                        schedule_to_close_timeout=timeouts.schedule_to_close_timeout,
                        heartbeat_timeout=timedelta(seconds=60),
                        retry_policy=build_stage_retry_policy(),
                    )
                    self._categories_completed += 1
                    self._records_inserted += cat_out.raw_observations_inserted
                    self._zero_result_tasks += cat_out.zero_result_tasks
                    self._failed_tasks += cat_out.failed_tasks
                    self._limit_reached_tasks += cat_out.limit_reached_tasks
                    self._businesses_with_details += cat_out.businesses_with_details
                    self._reviews_collected += cat_out.reviews_collected
                    self._services_collected += cat_out.services_collected
                    self._photos_indexed += cat_out.photos_indexed
                    self._businesses_discovered += cat_out.businesses_discovered
                    self._csv_rows_written += cat_out.csv_rows_written
                    total_pages += cat_out.total_tasks

                if not self._stop_requested:
                    self._states_completed.append(f"{country_code}-{state_code}")

        self._current_country = None
        self._current_state = None
        self._current_category = None
        return GoogleMapsWorkflowOutput(
            source_key=payload.source_key,
            run_id=payload.run_id,
            job_key=f"orchestrated:{payload.run_id}",
            pages_fetched=total_pages,
            records_inserted=self._records_inserted,
            duplicates_skipped=0,
            completed=not self._stop_requested,
            states_completed=list(self._states_completed),
            categories_completed=self._categories_completed,
            zero_result_tasks=self._zero_result_tasks,
            failed_tasks=self._failed_tasks,
            limit_reached_tasks=self._limit_reached_tasks,
            stopped_early=self._stop_requested,
            businesses_with_details=self._businesses_with_details,
            reviews_collected=self._reviews_collected,
            services_collected=self._services_collected,
            photos_indexed=self._photos_indexed,
            businesses_discovered=self._businesses_discovered,
            csv_rows_written=self._csv_rows_written,
        )
