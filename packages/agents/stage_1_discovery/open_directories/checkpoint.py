"""Open Directory checkpointing and independent collection execution runner."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from sqlalchemy.orm import Session

from packages.agents.stage_1_discovery.base_connector import (
    DiscoverySearchQuery,
    SourceChannel,
)
from packages.agents.stage_1_discovery.open_directories.storage import OpenDirectoryRawStore
from packages.agents.stage_1_discovery.source_registry import SourceRegistryService
from packages.core.config import PlatformSettings
from packages.core.logging import get_logger
from packages.services.checkpoint import StageCheckpointService

_logger = get_logger("packages.agents.stage_1_discovery.open_directories.pipeline")


def build_open_directory_job_key(query: DiscoverySearchQuery, *, source_key: str) -> str:
    """Build deterministic job key for a single Open Directory source slice."""
    return ":".join(
        [
            source_key,
            query.area.country_code.upper(),
            (query.area.state_code or "ALL").upper(),
            (query.keyword or "ALL").lower(),
        ]
    )


@dataclass(frozen=True)
class OpenDirectoryCollectionSummary:
    """Execution summary returned by an Open Directory Stage 1 job."""

    source_key: str
    run_id: str
    job_key: str
    pages_fetched: int
    records_inserted: int
    duplicates_skipped: int
    completed: bool
    resume_cursor: str | None
    artifact_uris: tuple[str, ...]


class OpenDirectoryCheckpointManager:
    """Checkpoint manager locked strictly to source_channel='open_directory'."""

    def __init__(self, session: Session) -> None:
        self._service = StageCheckpointService(session)

    def get_resume_cursor(self, *, source_key: str, job_key: str) -> str | None:
        return self._service.get_resume_cursor(
            source_key=source_key,
            source_channel=SourceChannel.OPEN_DIRECTORY.value,
            job_key=job_key,
        )

    def save_page_progress(
        self,
        *,
        source_key: str,
        job_key: str,
        region_code: str | None,
        cursor_token: str | None,
        records_collected: int,
        attempts: int,
        checkpoint_state: dict[str, Any],
    ) -> None:
        self._service.save_progress(
            source_key=source_key,
            source_channel=SourceChannel.OPEN_DIRECTORY.value,
            job_key=job_key,
            region_code=region_code,
            cursor_token=cursor_token,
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
        records_collected: int,
        attempts: int,
        checkpoint_state: dict[str, Any],
    ) -> None:
        self._service.mark_completed(
            source_key=source_key,
            source_channel=SourceChannel.OPEN_DIRECTORY.value,
            job_key=job_key,
            region_code=region_code,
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
        records_collected: int,
        attempts: int,
        checkpoint_state: dict[str, Any],
    ) -> None:
        self._service.mark_failed(
            source_key=source_key,
            source_channel=SourceChannel.OPEN_DIRECTORY.value,
            job_key=job_key,
            error=error,
            run_id=run_id,
            stage_name="stage_1_discovery",
            region_code=region_code,
            cursor_token=cursor_token,
            records_collected=records_collected,
            attempts=attempts,
            checkpoint_state=checkpoint_state,
        )


async def execute_open_directory_collection(
    session: Session,
    *,
    registry: SourceRegistryService,
    source_key: str,
    query: DiscoverySearchQuery,
    settings: PlatformSettings,
    raw_store: OpenDirectoryRawStore,
    job_key: str | None = None,
    attempts: int = 1,
    heartbeat_cb: Any = None,
) -> OpenDirectoryCollectionSummary:
    """Run policy-validated, checkpointed Open Directory collection isolated per source."""
    source_def, _policy, connector = registry.authorize_execution(
        session,
        source_key,
        mode=query.mode,
        country_code=query.area.country_code,
        settings=settings,
    )
    resolved_job_key = job_key or build_open_directory_job_key(query, source_key=source_key)
    cp_mgr = OpenDirectoryCheckpointManager(session)
    existing_snapshot = StageCheckpointService(session).get_snapshot(
        source_key=source_key,
        source_channel=SourceChannel.OPEN_DIRECTORY.value,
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
                    records_collected=cumulative_records,
                    attempts=attempts,
                    checkpoint_state={"last_page": page.page_number, "run_id": query.run_id},
                )
            else:
                cp_mgr.mark_completed(
                    source_key=source_key,
                    job_key=resolved_job_key,
                    region_code=region_code,
                    records_collected=cumulative_records,
                    attempts=attempts,
                    checkpoint_state={"last_page": page.page_number, "run_id": query.run_id},
                )

            if heartbeat_cb is not None:
                heartbeat_cb(
                    SourceChannel.OPEN_DIRECTORY.value,
                    step=f"{source_key}:page-{page.page_number}",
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
            records_collected=cumulative_records,
            attempts=attempts,
            checkpoint_state={"run_id": query.run_id, "pages_fetched": pages_fetched},
        )
        session.commit()
        raise
    finally:
        await connector.close()

    _logger.info(
        "Open Directory collection slice finished",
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
    return OpenDirectoryCollectionSummary(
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
