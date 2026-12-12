"""Sequential Country->State->Category & bounded-concurrency Tile Google Maps Stage 1 runner."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from packages.agents.stage_1_discovery.base_connector import (
    CollectionMode,
    DiscoveryPageResult,
    DiscoverySearchQuery,
    GeoSearchArea,
    SourceChannel,
)
from packages.agents.stage_1_discovery.google_maps.connector import (
    GOOGLE_MAPS_SOURCE_KEY,
    GoogleMapsConnector,
)
from packages.agents.stage_1_discovery.google_maps.deep_extractor import (
    enrich_discovered_business_deep,
)
from packages.agents.stage_1_discovery.google_maps.geography import (
    GeneratedGeoTile,
    list_states_for_country,
    prepare_and_persist_state_tiles,
    resolve_state_boundary,
    subdivide_geo_tile,
)
from packages.agents.stage_1_discovery.google_maps.parser import GoogleMapsParseError
from packages.agents.stage_1_discovery.google_maps.storage import GoogleMapsRawStore
from packages.agents.stage_1_discovery.google_maps.taxonomy import (
    DEFAULT_TAXONOMY_CSV_PATH,
    MainCategoryExecutionGroup,
    TaxonomySearchTarget,
    build_category_execution_plan,
    build_localized_search_query,
    import_taxonomy_file,
)
from packages.agents.stage_1_discovery.source_registry import SourceRegistryService
from packages.core.config import PlatformSettings
from packages.core.exceptions import BlockedAccessError, ConnectorError, RateLimitError
from packages.core.logging import get_logger, redact_text
from packages.database.models import (
    GoogleMapsDiscoveredBusiness,
    GoogleMapsScrapeTask,
    RawObservation,
)
from packages.database.repositories import (
    AuditProvenanceRepository,
    DeadLetterRepository,
    GoogleMapsStage1Repository,
)
from packages.services.checkpoint import StageCheckpointService

_logger = get_logger("packages.agents.stage_1_discovery.google_maps.orchestrator")


@dataclass(frozen=True)
class CategoryExecutionOutcome:
    """Summary metrics after executing one main category across all tiles of a state."""

    run_id: str
    country_code: str
    state_code: str
    category_id: str
    category_name: str
    total_tasks: int
    completed_tasks: int
    zero_result_tasks: int
    failed_tasks: int
    skipped_resumed_tasks: int
    businesses_discovered: int
    raw_observations_inserted: int
    limit_reached_tasks: int = 0
    cancelled: bool = False
    businesses_with_details: int = 0
    reviews_collected: int = 0
    services_collected: int = 0
    photos_indexed: int = 0


@dataclass(frozen=True)
class OrchestratedRunSummary:
    """Full Country -> State -> Category run summary for Stage 1 Google Maps."""

    run_id: str
    countries_processed: tuple[str, ...]
    states_processed: tuple[str, ...]
    categories_completed: int
    total_businesses_discovered: int
    total_raw_observations: int
    stopped_early: bool
    outcomes: tuple[CategoryExecutionOutcome, ...]
    limit_reached_tasks: int = 0
    total_businesses_with_details: int = 0
    total_reviews_collected: int = 0
    total_services_collected: int = 0
    total_photos_indexed: int = 0


def _build_task_key(
    *,
    country_code: str,
    state_code: str,
    category_id: str,
    subcategory_id: str,
    level_3_id: str | None,
    tile_id: str,
) -> str:
    l3_seg = level_3_id or "L2"
    return f"{country_code}:{state_code}:{category_id}:{subcategory_id}:{l3_seg}:{tile_id}"


def _persist_page_businesses(
    session: Session,
    *,
    raw_store: GoogleMapsRawStore,
    source_id: UUID,
    source_key: str,
    run_id: str,
    task: GoogleMapsScrapeTask,
    target: TaxonomySearchTarget,
    page: DiscoveryPageResult,
    repo: GoogleMapsStage1Repository,
) -> tuple[int, int, list[GoogleMapsDiscoveredBusiness]]:
    """Persist immutable raw JSONL/observations + linked structured business records."""
    persisted = raw_store.persist_page(
        session,
        source_id=source_id,
        source_key=source_key,
        run_id=run_id,
        page=page,
    )
    audit = AuditProvenanceRepository(session)
    biz_created = 0
    biz_rows: list[GoogleMapsDiscoveredBusiness] = []

    for rec in page.records:
        raw_obs = session.scalar(
            select(RawObservation)
            .where(
                RawObservation.source_key == source_key,
                RawObservation.external_record_id == rec.external_record_id,
            )
            .order_by(RawObservation.collected_at.desc())
            .limit(1)
        )
        if raw_obs is None:
            continue

        ext = rec.extracted_fields
        biz_row, created = repo.upsert_discovered_business(
            raw_observation_id=raw_obs.id,
            task_id=task.id,
            taxonomy_entry_id=target.entry_id,
            source_id=source_id,
            run_id=run_id,
            country_code=task.country_code,
            state_code=task.state_code,
            state_name=task.state_name,
            category_id=task.category_id,
            category_name=task.category_name,
            subcategory_id=task.subcategory_id,
            subcategory_name=task.subcategory_name,
            level_3_id=task.level_3_id,
            tile_id=task.tile_id,
            place_id=str(ext.get("place_id") or rec.external_record_id),
            cid=ext.get("cid"),
            ftid=ext.get("ftid"),
            business_name=str(ext.get("business_name") or "Unknown Business"),
            primary_category=ext.get("primary_category") or ext.get("category"),
            additional_categories=list(ext.get("additional_categories") or []),
            address=ext.get("address"),
            city=ext.get("city"),
            postal_code=ext.get("postal_code"),
            latitude=float(ext["latitude"]) if ext.get("latitude") is not None else None,
            longitude=float(ext["longitude"]) if ext.get("longitude") is not None else None,
            phone=ext.get("phone"),
            international_phone=ext.get("international_phone"),
            website=ext.get("website"),
            listing_url=ext.get("listing_url"),
            rating=float(ext["rating"]) if ext.get("rating") is not None else None,
            review_count=int(ext["review_count"]) if ext.get("review_count") is not None else None,
            business_status=ext.get("business_status"),
            description=ext.get("description"),
            opening_hours=ext.get("opening_hours"),
            price_info=ext.get("price_info"),
            services=list(ext.get("services") or []),
            attributes=dict(ext.get("attributes") or {}),
            metadata=dict(ext.get("metadata") or {}),
        )
        if created:
            biz_created += 1
            audit.record_provenance(
                entity_type="google_maps_business",
                entity_id=str(biz_row.id),
                field_name="raw_extraction",
                source_key=source_key,
                observation_id=raw_obs.id,
                extraction_version="1.1.0",
                confidence=1.0,
            )
        biz_rows.append(biz_row)

    return biz_created, persisted.inserted_count, biz_rows


async def execute_category_across_tiles(
    session: Session,
    *,
    run_id: str,
    source_id: UUID,
    source_key: str,
    connector: GoogleMapsConnector,
    settings: PlatformSettings,
    raw_store: GoogleMapsRawStore,
    country_code: str,
    state_code: str,
    state_name: str,
    category_group: MainCategoryExecutionGroup,
    tiles: list[tuple[GeneratedGeoTile, Any]],
    mode: CollectionMode = CollectionMode.FIXTURE,
    page_size: int = 20,
    max_pages_per_task: int = 5,
    max_tile_concurrency: int | None = None,
    max_task_retries: int | None = None,
    result_threshold: int | None = None,
    max_subdivision_depth: int | None = None,
    language_preference: str | None = None,
    strict_fixture_category: bool = True,
    collect_deep_details: bool = True,
    max_review_pages: int = 10,
    stop_check: Callable[[], bool] | None = None,
    heartbeat_cb: Callable[..., None] | None = None,
    session_factory: sessionmaker[Session] | None = None,
) -> CategoryExecutionOutcome:
    """Execute one approved Main Category (general + subcategories) across all state tiles."""
    repo = GoogleMapsStage1Repository(session)
    cp_service = StageCheckpointService(session)
    dlq = DeadLetterRepository(session)

    effective_concurrency = max(
        1,
        max_tile_concurrency
        if max_tile_concurrency is not None
        else settings.google_maps_max_concurrency,
    )
    effective_retries = max(
        0,
        max_task_retries if max_task_retries is not None else settings.google_maps_max_retries,
    )
    effective_threshold = max(
        1,
        result_threshold if result_threshold is not None else settings.google_maps_result_threshold,
    )
    effective_max_depth = max(
        0,
        max_subdivision_depth
        if max_subdivision_depth is not None
        else settings.google_maps_max_subdivision_depth,
    )

    # Create or load durable checkpoint tasks for every (target, tile) in this category
    work_items: list[tuple[GoogleMapsScrapeTask, TaxonomySearchTarget, GeneratedGeoTile]] = []
    skipped_resumed = 0

    for target in category_group.targets:
        query_text, lang = build_localized_search_query(
            target,
            country_code=country_code,
            state_name=state_name,
            language_preference=language_preference,
        )
        for geo_tile, tile_row in tiles:
            t_key = _build_task_key(
                country_code=country_code,
                state_code=state_code,
                category_id=target.category_id,
                subcategory_id=target.subcategory_id,
                level_3_id=target.level_3_id,
                tile_id=geo_tile.tile_id,
            )
            task, _created = repo.get_or_create_task(
                run_id=run_id,
                task_key=t_key,
                source_id=source_id,
                taxonomy_entry_id=target.entry_id,
                geo_tile_uuid=tile_row.id if tile_row is not None else None,
                country_code=country_code,
                state_code=state_code,
                state_name=state_name,
                category_id=target.category_id,
                category_name=target.category_name,
                subcategory_id=target.subcategory_id,
                subcategory_name=target.subcategory_name,
                level_3_id=target.level_3_id,
                tile_id=geo_tile.tile_id,
                search_query=query_text,
                search_language=lang,
            )
            if task.status in {"completed", "completed_zero_results", "limit_reached"}:
                skipped_resumed += 1
                continue
            work_items.append((task, target, geo_tile))

    # Rehydrate any non-terminal child tile tasks created during prior adaptive subdivision
    from packages.database.models import GoogleMapsGeoTile

    known_task_ids = {t.id for t, _, _ in work_items}
    target_by_id = {(tgt.subcategory_id, tgt.level_3_id): tgt for tgt in category_group.targets}
    existing_cat_tasks = list(
        session.scalars(
            select(GoogleMapsScrapeTask).where(
                GoogleMapsScrapeTask.run_id == run_id,
                GoogleMapsScrapeTask.country_code == country_code,
                GoogleMapsScrapeTask.state_code == state_code,
                GoogleMapsScrapeTask.category_id == category_group.category_id,
            )
        ).all()
    )
    root_tile_ids = {gt.tile_id for gt, _ in tiles}
    for ex_task in existing_cat_tasks:
        if ex_task.tile_id in root_tile_ids or ex_task.id in known_task_ids:
            continue
        if ex_task.status in {"completed", "completed_zero_results", "limit_reached"}:
            skipped_resumed += 1
            continue
        matched_target = target_by_id.get((ex_task.subcategory_id, ex_task.level_3_id))
        if matched_target is None:
            continue
        tile_db = session.scalar(
            select(GoogleMapsGeoTile).where(GoogleMapsGeoTile.tile_id == ex_task.tile_id)
        )
        if tile_db is None:
            continue
        child_meta = tile_db.metadata_json or {}
        rehydrated_tile = GeneratedGeoTile(
            tile_id=tile_db.tile_id,
            country_code=tile_db.country_code,
            state_code=tile_db.state_code,
            state_name=tile_db.state_name,
            row_idx=tile_db.row_idx,
            col_idx=tile_db.col_idx,
            min_lat=tile_db.min_lat,
            max_lat=tile_db.max_lat,
            min_lon=tile_db.min_lon,
            max_lon=tile_db.max_lon,
            center_lat=tile_db.center_lat,
            center_lon=tile_db.center_lon,
            radius_km=tile_db.radius_km,
            overlap_km=tile_db.overlap_km,
            parent_tile_id=child_meta.get("parent_tile_id"),
            depth=int(child_meta.get("depth") or 1),
        )
        work_items.append((ex_task, matched_target, rehydrated_tile))
        known_task_ids.add(ex_task.id)

    session.commit()

    sem = asyncio.Semaphore(effective_concurrency)
    db_lock = asyncio.Lock()

    total_tasks_seen = len(work_items) + skipped_resumed
    completed_cnt = 0
    zero_res_cnt = 0
    limit_reached_cnt = 0
    failed_cnt = 0
    biz_cnt = 0
    raw_cnt = 0
    deep_details_cnt = 0
    deep_reviews_cnt = 0
    deep_services_cnt = 0
    deep_photos_cnt = 0
    cancelled_flag = False

    async def _run_one_task(
        task: GoogleMapsScrapeTask,
        target: TaxonomySearchTarget,
        geo_tile: GeneratedGeoTile,
        next_wave: list[tuple[GoogleMapsScrapeTask, TaxonomySearchTarget, GeneratedGeoTile]],
    ) -> None:
        nonlocal total_tasks_seen, completed_cnt, zero_res_cnt, limit_reached_cnt, failed_cnt, biz_cnt, raw_cnt, deep_details_cnt, deep_reviews_cnt, deep_services_cnt, deep_photos_cnt, skipped_resumed, cancelled_flag

        if stop_check is not None and stop_check():
            async with db_lock:
                cancelled_flag = True
                repo.mark_task_status(task, status="cancelled")
                session.commit()
            return

        async with sem:
            cursor: str | None = task.cursor_token
            pages_fetched = task.pages_fetched
            task_biz = task.records_discovered
            retries = task.retry_count
            last_meta: dict[str, Any] = {}
            threshold_hit_any = False

            async with db_lock:
                repo.mark_task_status(task, status="running", cursor_token=cursor)
                session.commit()

            while True:
                if stop_check is not None and stop_check():
                    async with db_lock:
                        cancelled_flag = True
                        repo.mark_task_status(
                            task,
                            status="cancelled",
                            pages_fetched=pages_fetched,
                            records_discovered=task_biz,
                            cursor_token=cursor,
                        )
                        session.commit()
                    return

                page_query = DiscoverySearchQuery(
                    keyword=task.search_query if mode != CollectionMode.FIXTURE else (
                        target.category_name.split()[0] if strict_fixture_category is False else ""
                    ),
                    category=target.subcategory_id if strict_fixture_category else None,
                    area=GeoSearchArea(
                        country_code=country_code,
                        state_code=state_code,
                        latitude=geo_tile.center_lat,
                        longitude=geo_tile.center_lon,
                        radius_km=geo_tile.radius_km,
                        tile_id=geo_tile.tile_id,
                    ),
                    cursor_token=cursor,
                    page_size=page_size,
                    max_pages=max_pages_per_task,
                    mode=mode,
                    run_id=run_id,
                    extra_params={
                        "page_number": pages_fetched + 1,
                        "formatted_text_query": task.search_query,
                        "language_code": task.search_language,
                        "strict_category": strict_fixture_category,
                    },
                )

                try:
                    page = await connector.fetch_page(page_query, settings=settings)
                except GoogleMapsParseError as p_exc:
                    async with db_lock:
                        repo.mark_task_status(
                            task,
                            status="failed",
                            pages_fetched=pages_fetched,
                            records_discovered=task_biz,
                            retry_count=retries,
                            error_type="GoogleMapsParseError",
                            last_error=redact_text(str(p_exc)),
                        )
                        dlq.record_failure(
                            stage_name="stage_1_discovery",
                            source_key=source_key,
                            error_type="GoogleMapsParseError",
                            error_message=redact_text(str(p_exc)),
                            run_id=run_id,
                            external_record_id=task.task_key,
                            payload_json={"query": task.search_query, "tile_id": geo_tile.tile_id},
                        )
                        session.commit()
                        failed_cnt += 1
                    return
                except (RateLimitError, ConnectorError, BlockedAccessError) as r_exc:
                    is_retryable = getattr(r_exc, "retryable", True) and not isinstance(
                        r_exc, BlockedAccessError
                    )
                    if is_retryable and retries < effective_retries:
                        retries += 1
                        async with db_lock:
                            repo.mark_task_status(
                                task,
                                status="retry_pending",
                                retry_count=retries,
                                error_type=type(r_exc).__name__,
                                last_error=redact_text(str(r_exc)),
                            )
                            session.commit()
                        await asyncio.sleep(min(2.0, 0.05 * (2**retries)))
                        continue

                    async with db_lock:
                        repo.mark_task_status(
                            task,
                            status="failed",
                            pages_fetched=pages_fetched,
                            records_discovered=task_biz,
                            retry_count=retries,
                            error_type=type(r_exc).__name__,
                            last_error=redact_text(str(r_exc)),
                        )
                        dlq.record_failure(
                            stage_name="stage_1_discovery",
                            source_key=source_key,
                            error_type=type(r_exc).__name__,
                            error_message=redact_text(str(r_exc)),
                            run_id=run_id,
                            external_record_id=task.task_key,
                            payload_json={"query": task.search_query, "tile_id": geo_tile.tile_id},
                        )
                        session.commit()
                        failed_cnt += 1
                    return

                async with db_lock:
                    created_biz, inserted_raw, page_businesses = _persist_page_businesses(
                        session,
                        raw_store=raw_store,
                        source_id=source_id,
                        source_key=source_key,
                        run_id=run_id,
                        task=task,
                        target=target,
                        page=page,
                        repo=repo,
                    )
                    pages_fetched += 1
                    task_biz += created_biz
                    biz_cnt += created_biz
                    raw_cnt += inserted_raw
                    if page.metadata.get("hit_result_threshold") or len(page.records) >= effective_threshold:
                        threshold_hit_any = True
                    cursor = page.next_cursor
                    last_meta = {
                        "query": task.search_query,
                        "tile_id": geo_tile.tile_id,
                        "tile_depth": geo_tile.depth,
                        "pages_fetched": pages_fetched,
                        **page.metadata,
                    }

                    cp_service.save_progress(
                        source_key=source_key,
                        source_channel=SourceChannel.GOOGLE_MAPS.value,
                        job_key=f"{run_id}:{task.task_key}",
                        region_code=f"{country_code}-{state_code}",
                        cursor_token=cursor,
                        tile_id=geo_tile.tile_id,
                        records_collected=task_biz,
                        attempts=1 + retries,
                        checkpoint_state=last_meta,
                    )
                    session.commit()

                if collect_deep_details and page_businesses:
                    for biz_row in page_businesses:
                        deep_out = await enrich_discovered_business_deep(
                            session,
                            business=biz_row,
                            connector=connector,
                            raw_store=raw_store,
                            settings=settings,
                            mode=mode,
                            max_review_pages=max_review_pages,
                            max_retries=effective_retries,
                            db_lock=db_lock,
                        )
                        async with db_lock:
                            if deep_out.detail_status in {"completed", "partial"}:
                                deep_details_cnt += 1
                            deep_reviews_cnt += deep_out.reviews_inserted
                            deep_services_cnt += deep_out.services_count
                            deep_photos_cnt += deep_out.photos_count

                if heartbeat_cb is not None:
                    heartbeat_cb(
                        SourceChannel.GOOGLE_MAPS.value,
                        step=f"{country_code}-{state_code}:{target.category_id}",
                        processed=completed_cnt + zero_res_cnt + limit_reached_cnt,
                        total=max(1, total_tasks_seen),
                    )

                if not page.has_more or pages_fetched >= max_pages_per_task:
                    break

            async with db_lock:
                is_zero = task_biz == 0
                needs_subdivision = (
                    not is_zero
                    and (threshold_hit_any or task_biz >= effective_threshold)
                )
                if is_zero:
                    final_status = "completed_zero_results"
                    zero_res_cnt += 1
                elif needs_subdivision and geo_tile.depth >= effective_max_depth:
                    final_status = "limit_reached"
                    last_meta["limit_reached"] = True
                    limit_reached_cnt += 1
                else:
                    final_status = "completed"
                    completed_cnt += 1

                if needs_subdivision and geo_tile.depth < effective_max_depth:
                    child_tiles = subdivide_geo_tile(geo_tile)
                    last_meta["subdivided"] = True
                    last_meta["child_tiles_count"] = len(child_tiles)
                    for child in child_tiles:
                        c_row = repo.upsert_geo_tile(
                            tile_id=child.tile_id,
                            country_code=child.country_code,
                            state_code=child.state_code,
                            state_name=child.state_name,
                            row_idx=child.row_idx,
                            col_idx=child.col_idx,
                            min_lat=child.min_lat,
                            max_lat=child.max_lat,
                            min_lon=child.min_lon,
                            max_lon=child.max_lon,
                            center_lat=child.center_lat,
                            center_lon=child.center_lon,
                            radius_km=child.radius_km,
                            overlap_km=child.overlap_km,
                            boundary_method="adaptive_quadtree",
                            metadata_json={
                                "parent_tile_id": child.parent_tile_id,
                                "depth": child.depth,
                            },
                        )
                        c_key = _build_task_key(
                            country_code=country_code,
                            state_code=state_code,
                            category_id=target.category_id,
                            subcategory_id=target.subcategory_id,
                            level_3_id=target.level_3_id,
                            tile_id=child.tile_id,
                        )
                        c_task, _c_created = repo.get_or_create_task(
                            run_id=run_id,
                            task_key=c_key,
                            source_id=source_id,
                            taxonomy_entry_id=target.entry_id,
                            geo_tile_uuid=c_row.id,
                            country_code=country_code,
                            state_code=state_code,
                            state_name=state_name,
                            category_id=target.category_id,
                            category_name=target.category_name,
                            subcategory_id=target.subcategory_id,
                            subcategory_name=target.subcategory_name,
                            level_3_id=target.level_3_id,
                            tile_id=child.tile_id,
                            search_query=task.search_query,
                            search_language=task.search_language,
                        )
                        if c_task.status not in {"completed", "completed_zero_results", "limit_reached"}:
                            total_tasks_seen += 1
                            next_wave.append((c_task, target, child))
                        else:
                            total_tasks_seen += 1
                            skipped_resumed += 1

                repo.mark_task_status(
                    task,
                    status=final_status,
                    pages_fetched=pages_fetched,
                    records_discovered=task_biz,
                    zero_result_flag=is_zero,
                    retry_count=retries,
                    cursor_token=None,
                    response_metadata_json=last_meta,
                )
                cp_service.mark_completed(
                    source_key=source_key,
                    source_channel=SourceChannel.GOOGLE_MAPS.value,
                    job_key=f"{run_id}:{task.task_key}",
                    region_code=f"{country_code}-{state_code}",
                    tile_id=geo_tile.tile_id,
                    records_collected=task_biz,
                    attempts=1 + retries,
                    checkpoint_state=last_meta,
                )
                session.commit()

    current_wave = work_items
    while current_wave:
        wave_children: list[tuple[GoogleMapsScrapeTask, TaxonomySearchTarget, GeneratedGeoTile]] = []
        await asyncio.gather(
            *[_run_one_task(t, tgt, gtile, wave_children) for t, tgt, gtile in current_wave]
        )
        current_wave = wave_children

    return CategoryExecutionOutcome(
        run_id=run_id,
        country_code=country_code,
        state_code=state_code,
        category_id=category_group.category_id,
        category_name=category_group.category_name,
        total_tasks=total_tasks_seen,
        completed_tasks=completed_cnt,
        zero_result_tasks=zero_res_cnt,
        failed_tasks=failed_cnt,
        skipped_resumed_tasks=skipped_resumed,
        businesses_discovered=biz_cnt,
        raw_observations_inserted=raw_cnt,
        limit_reached_tasks=limit_reached_cnt,
        cancelled=cancelled_flag,
        businesses_with_details=deep_details_cnt,
        reviews_collected=deep_reviews_cnt,
        services_collected=deep_services_cnt,
        photos_indexed=deep_photos_cnt,
    )


async def execute_full_google_maps_pipeline(
    session: Session,
    *,
    run_id: str,
    registry: SourceRegistryService,
    settings: PlatformSettings,
    raw_store: GoogleMapsRawStore,
    source_key: str = GOOGLE_MAPS_SOURCE_KEY,
    country_sequence: tuple[str, ...] = ("US", "MX"),
    state_codes_by_country: dict[str, list[str]] | None = None,
    category_ids: list[str] | None = None,
    include_subcategories: bool = True,
    max_subcategories_per_category: int | None = None,
    taxonomy_path: Path = DEFAULT_TAXONOMY_CSV_PATH,
    mode: CollectionMode = CollectionMode.FIXTURE,
    cell_step_km: float = 120.0,
    max_grid_axis: int = 8,
    max_tile_concurrency: int | None = None,
    page_size: int = 20,
    max_pages_per_task: int = 5,
    max_task_retries: int | None = None,
    result_threshold: int | None = None,
    max_subdivision_depth: int | None = None,
    strict_fixture_category: bool = True,
    collect_deep_details: bool = True,
    max_review_pages: int = 10,
    stop_check: Callable[[], bool] | None = None,
    heartbeat_cb: Callable[..., None] | None = None,
) -> OrchestratedRunSummary:
    """Execute Country -> State (sequential) -> Category (sequential across tiles) discovery."""
    repo = GoogleMapsStage1Repository(session)
    if repo.get_active_taxonomy_version() is None:
        import_taxonomy_file(session, source_path=taxonomy_path)
        session.commit()
    tax_version = repo.get_active_taxonomy_version()
    assert tax_version is not None

    countries_done: list[str] = []
    states_done: list[str] = []
    outcomes: list[CategoryExecutionOutcome] = []
    total_biz = 0
    total_raw = 0
    total_limit_reached = 0
    total_deep_details = 0
    total_deep_reviews = 0
    total_deep_services = 0
    total_deep_photos = 0
    stopped = False

    for country in country_sequence:
        cc = country.strip().upper()
        if stop_check is not None and stop_check():
            stopped = True
            break

        source_def, _policy, connector = registry.authorize_execution(
            session,
            source_key,
            mode=mode,
            country_code=cc,
            settings=settings,
        )

        entries = repo.list_active_entries_for_country(
            version_id=tax_version.id,
            country_code=cc,
            category_ids=category_ids,
        )
        cat_groups = build_category_execution_plan(
            entries,
            country_code=cc,
            include_subcategories=include_subcategories,
            max_subcategories_per_category=max_subcategories_per_category,
        )

        if state_codes_by_country and cc in state_codes_by_country:
            state_specs = [resolve_state_boundary(cc, sc) for sc in state_codes_by_country[cc]]
        else:
            state_specs = list_states_for_country(cc)

        try:
            for state_spec in state_specs:
                if stop_check is not None and stop_check():
                    stopped = True
                    break

                tiles = prepare_and_persist_state_tiles(
                    session,
                    country_code=cc,
                    state_code=state_spec.state_code,
                    cell_step_km=cell_step_km,
                    max_grid_axis=max_grid_axis,
                )
                session.commit()

                # Strictly process ONE approved Main Category at a time across all state tiles
                for group in cat_groups:
                    if stop_check is not None and stop_check():
                        stopped = True
                        break

                    outcome = await execute_category_across_tiles(
                        session,
                        run_id=run_id,
                        source_id=source_def.id,
                        source_key=source_key,
                        connector=connector,  # type: ignore[arg-type]
                        settings=settings,
                        raw_store=raw_store,
                        country_code=cc,
                        state_code=state_spec.state_code,
                        state_name=state_spec.state_name,
                        category_group=group,
                        tiles=tiles,
                        mode=mode,
                        page_size=page_size,
                        max_pages_per_task=max_pages_per_task,
                        max_tile_concurrency=max_tile_concurrency,
                        max_task_retries=max_task_retries,
                        result_threshold=result_threshold,
                        max_subdivision_depth=max_subdivision_depth,
                        strict_fixture_category=strict_fixture_category,
                        collect_deep_details=collect_deep_details,
                        max_review_pages=max_review_pages,
                        stop_check=stop_check,
                        heartbeat_cb=heartbeat_cb,
                    )
                    outcomes.append(outcome)
                    total_biz += outcome.businesses_discovered
                    total_raw += outcome.raw_observations_inserted
                    total_limit_reached += outcome.limit_reached_tasks
                    total_deep_details += outcome.businesses_with_details
                    total_deep_reviews += outcome.reviews_collected
                    total_deep_services += outcome.services_collected
                    total_deep_photos += outcome.photos_indexed
                    if outcome.cancelled:
                        stopped = True
                        break

                if stopped:
                    break
                states_done.append(f"{cc}-{state_spec.state_code}")
        finally:
            await connector.close()

        if stopped:
            break
        countries_done.append(cc)

    _logger.info(
        "Google Maps orchestrated Stage 1 run finished",
        extra={
            "run_id": run_id,
            "metadata": {
                "countries": countries_done,
                "states_completed": len(states_done),
                "categories_completed": len(outcomes),
                "businesses_discovered": total_biz,
                "stopped_early": stopped,
            },
        },
    )
    return OrchestratedRunSummary(
        run_id=run_id,
        countries_processed=tuple(countries_done),
        states_processed=tuple(states_done),
        categories_completed=len(outcomes),
        total_businesses_discovered=total_biz,
        total_raw_observations=total_raw,
        stopped_early=stopped,
        outcomes=tuple(outcomes),
        limit_reached_tasks=total_limit_reached,
        total_businesses_with_details=total_deep_details,
        total_reviews_collected=total_deep_reviews,
        total_services_collected=total_deep_services,
        total_photos_indexed=total_deep_photos,
    )
