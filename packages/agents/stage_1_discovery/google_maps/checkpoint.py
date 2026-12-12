"""Google Maps checkpointing and independent page-by-page collection runner."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from sqlalchemy.orm import Session

from packages.agents.stage_1_discovery.base_connector import (
    DiscoverySearchQuery,
    SourceChannel,
)
from packages.agents.stage_1_discovery.google_maps.connector import GOOGLE_MAPS_SOURCE_KEY
from packages.agents.stage_1_discovery.google_maps.storage import GoogleMapsRawStore
from packages.agents.stage_1_discovery.source_registry import SourceRegistryService
from packages.core.config import PlatformSettings
from packages.core.logging import get_logger
from packages.services.checkpoint import StageCheckpointService

_logger = get_logger("packages.agents.stage_1_discovery.google_maps.pipeline")


def build_google_maps_job_key(query: DiscoverySearchQuery, source_key: str = GOOGLE_MAPS_SOURCE_KEY) -> str:
    """Build a deterministic job key for a Google Maps geo/keyword slice."""
    parts = [
        source_key,
        query.area.country_code.upper(),
        (query.area.state_code or "ALL").upper(),
        (query.area.city or "ALL").lower(),
        (query.category or "ALL").lower(),
        (query.keyword or "ALL").lower(),
        query.area.tile_id or "notile",
    ]
    return ":".join(parts)


@dataclass(frozen=True)
class GoogleMapsCollectionSummary:
    """Execution summary returned by Google Maps Stage 1 collection."""

    source_key: str
    run_id: str
    job_key: str
    pages_fetched: int
    records_inserted: int
    duplicates_skipped: int
    completed: bool
    resume_cursor: str | None
    artifact_uris: tuple[str, ...]


class GoogleMapsCheckpointManager:
    """Checkpoint manager locked strictly to source_channel='google_maps'."""

    def __init__(self, session: Session) -> None:
        self._service = StageCheckpointService(session)

    def get_resume_cursor(self, *, source_key: str, job_key: str) -> str | None:
        return self._service.get_resume_cursor(
            source_key=source_key,
            source_channel=SourceChannel.GOOGLE_MAPS.value,
            job_key=job_key,
        )

    def save_page_progress(
        self,
        *,
        source_key: str,
        job_key: str,
        region_code: str | None,
        cursor_token: str | None,
        tile_id: str | None,
        records_collected: int,
        attempts: int,
        checkpoint_state: dict[str, Any],
    ) -> None:
        self._service.save_progress(
            source_key=source_key,
            source_channel=SourceChannel.GOOGLE_MAPS.value,
            job_key=job_key,
            region_code=region_code,
            cursor_token=cursor_token,
            tile_id=tile_id,
            records_collected=records_collected,
            attempts=attempts,
            checkpoint_state=checkpoint_state,
        )

    def mark_completed(
        self,
        *,
        source_key: str,
        job_key: str,
        region_code: str | None,
        tile_id: str | None,
        records_collected: int,
        attempts: int,
        checkpoint_state: dict[str, Any],
    ) -> None:
        self._service.mark_completed(
            source_key=source_key,
            source_channel=SourceChannel.GOOGLE_MAPS.value,
            job_key=job_key,
            region_code=region_code,
            tile_id=tile_id,
            records_collected=records_collected,
            attempts=attempts,
            checkpoint_state=checkpoint_state,
        )

    def mark_failed(
        self,
        *,
        source_key: str,
        job_key: str,
        error: Exception,
        run_id: str,
        region_code: str | None,
        cursor_token: str | None,
        tile_id: str | None,
        records_collected: int,
        attempts: int,
        checkpoint_state: dict[str, Any],
    ) -> None:
        self._service.mark_failed(
            source_key=source_key,
            source_channel=SourceChannel.GOOGLE_MAPS.value,
            job_key=job_key,
            error=error,
            run_id=run_id,
            stage_name="stage_1_discovery",
            region_code=region_code,
            cursor_token=cursor_token,
            tile_id=tile_id,
            records_collected=records_collected,
            attempts=attempts,
            checkpoint_state=checkpoint_state,
        )


async def execute_google_maps_collection(
    session: Session,
    *,
    registry: SourceRegistryService,
    query: DiscoverySearchQuery,
    settings: PlatformSettings,
    raw_store: GoogleMapsRawStore,
    source_key: str = GOOGLE_MAPS_SOURCE_KEY,
    job_key: str | None = None,
    attempts: int = 1,
    heartbeat_cb: Any = None,
) -> GoogleMapsCollectionSummary:
    """Run checkpointed, policy-validated Google Maps collection independently of other sources."""
    source_def, _policy, connector = registry.authorize_execution(
        session,
        source_key,
        mode=query.mode,
        country_code=query.area.country_code,
        settings=settings,
    )
    resolved_job_key = job_key or build_google_maps_job_key(query, source_key)
    cp_mgr = GoogleMapsCheckpointManager(session)
    existing_snapshot = StageCheckpointService(session).get_snapshot(
        source_key=source_key,
        source_channel=SourceChannel.GOOGLE_MAPS.value,
        job_key=resolved_job_key,
    )

    cursor = query.cursor_token
    if cursor is None and existing_snapshot is not None and existing_snapshot.status != "completed":
        cursor = existing_snapshot.cursor_token
    cumulative_records = existing_snapshot.records_collected if existing_snapshot else 0

    pages_fetched = 0
    inserted_total = 0
    duplicates_total = 0
    artifact_uris: list[str] = []
    region_code = (
        f"{query.area.country_code.upper()}-{query.area.state_code.upper()}"
        if query.area.state_code
        else query.area.country_code.upper()
    )
    has_more = True

    try:
        for _ in range(max(1, query.max_pages)):
            page_query = DiscoverySearchQuery(
                keyword=query.keyword,
                category=query.category,
                area=query.area,
                cursor_token=cursor,
                page_size=query.page_size,
                max_pages=query.max_pages,
                since_timestamp=query.since_timestamp,
                mode=query.mode,
                run_id=query.run_id,
                extra_params={**query.extra_params, "page_number": pages_fetched + 1},
            )
            page = await connector.fetch_page(page_query, settings=settings)
            persisted = raw_store.persist_page(
                session,
                source_id=source_def.id,
                source_key=source_key,
                run_id=query.run_id,
                page=page,
            )
            pages_fetched += 1
            inserted_total += persisted.inserted_count
            duplicates_total += persisted.duplicate_count
            cumulative_records += persisted.inserted_count
            artifact_uris.append(persisted.artifact_uri)

            cursor = page.next_cursor
            has_more = page.has_more

            if has_more and cursor is not None:
                cp_mgr.save_page_progress(
                    source_key=source_key,
                    job_key=resolved_job_key,
                    region_code=region_code,
                    cursor_token=cursor,
                    tile_id=query.area.tile_id,
                    records_collected=cumulative_records,
                    attempts=attempts,
                    checkpoint_state={"last_page": page.page_number, "run_id": query.run_id},
                )
            else:
                cp_mgr.mark_completed(
                    source_key=source_key,
                    job_key=resolved_job_key,
                    region_code=region_code,
                    tile_id=query.area.tile_id,
                    records_collected=cumulative_records,
                    attempts=attempts,
                    checkpoint_state={"last_page": page.page_number, "run_id": query.run_id},
                )

            if heartbeat_cb is not None:
                heartbeat_cb(
                    SourceChannel.GOOGLE_MAPS.value,
                    step=f"page-{page.page_number}",
                    processed=cumulative_records,
                    total=cumulative_records,
                )

            if not has_more:
                break
    except Exception as exc:
        session.rollback()
        cp_mgr.mark_failed(
            source_key=source_key,
            job_key=resolved_job_key,
            error=exc,
            run_id=query.run_id,
            region_code=region_code,
            cursor_token=cursor,
            tile_id=query.area.tile_id,
            records_collected=cumulative_records,
            attempts=attempts,
            checkpoint_state={"run_id": query.run_id, "pages_fetched": pages_fetched},
        )
        session.commit()
        raise
    finally:
        await connector.close()

    _logger.info(
        "Google Maps collection slice finished",
        extra={
            "source": source_key,
            "run_id": query.run_id,
            "metadata": {
                "pages_fetched": pages_fetched,
                "inserted": inserted_total,
                "duplicates": duplicates_total,
                "completed": not has_more,
            },
        },
    )
    return GoogleMapsCollectionSummary(
        source_key=source_key,
        run_id=query.run_id,
        job_key=resolved_job_key,
        pages_fetched=pages_fetched,
        records_inserted=inserted_total,
        duplicates_skipped=duplicates_total,
        completed=not has_more,
        resume_cursor=cursor if has_more else None,
        artifact_uris=tuple(artifact_uris),
    )
