"""Channel-isolated checkpoint management service for resumable collection."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from sqlalchemy.orm import Session

from packages.core.exceptions import ValidationError
from packages.core.logging import redact_text
from packages.database.models import CollectionCheckpoint
from packages.database.repositories import CheckpointRepository, DeadLetterRepository


@dataclass(frozen=True)
class CheckpointSnapshot:
    """Safe, serializable resume snapshot for a Stage 1 job."""

    source_key: str
    source_channel: str
    job_key: str
    status: str
    cursor_token: str | None
    tile_id: str | None
    records_collected: int
    attempts: int
    checkpoint_state: dict[str, Any]


class StageCheckpointService:
    """Manages source-isolated checkpoints and dead-letter failure tracking."""

    def __init__(self, session: Session) -> None:
        self._session = session
        self._checkpoints = CheckpointRepository(session)
        self._dlq = DeadLetterRepository(session)

    def get_snapshot(
        self,
        *,
        source_key: str,
        source_channel: str,
        job_key: str,
    ) -> CheckpointSnapshot | None:
        record = self._checkpoints.get_checkpoint(source_key=source_key, job_key=job_key)
        if record is None:
            return None
        if record.source_channel != source_channel:
            raise ValidationError(
                f"Checkpoint channel mismatch for source_key={source_key!r}: "
                f"expected {source_channel!r}, found {record.source_channel!r}"
            )
        return CheckpointSnapshot(
            source_key=record.source_key,
            source_channel=record.source_channel,
            job_key=record.job_key,
            status=record.status,
            cursor_token=record.cursor_token,
            tile_id=record.tile_id,
            records_collected=record.records_collected,
            attempts=record.attempts,
            checkpoint_state=dict(record.checkpoint_state),
        )

    def get_resume_cursor(
        self,
        *,
        source_key: str,
        source_channel: str,
        job_key: str,
    ) -> str | None:
        snapshot = self.get_snapshot(
            source_key=source_key,
            source_channel=source_channel,
            job_key=job_key,
        )
        if snapshot is None or snapshot.status == "completed":
            return None
        return snapshot.cursor_token

    def save_progress(
        self,
        *,
        source_key: str,
        source_channel: str,
        job_key: str,
        status: str = "running",
        region_code: str | None = None,
        cursor_token: str | None = None,
        tile_id: str | None = None,
        records_collected: int = 0,
        attempts: int = 1,
        checkpoint_state: dict[str, Any] | None = None,
    ) -> CollectionCheckpoint:
        existing = self._checkpoints.get_checkpoint(source_key=source_key, job_key=job_key)
        if existing is not None and existing.source_channel != source_channel:
            raise ValidationError(
                f"Cannot overwrite checkpoint owned by channel {existing.source_channel!r}"
            )
        return self._checkpoints.upsert_checkpoint(
            source_key=source_key,
            source_channel=source_channel,
            job_key=job_key,
            status=status,
            region_code=region_code,
            cursor_token=cursor_token,
            tile_id=tile_id,
            records_collected=records_collected,
            attempts=attempts,
            checkpoint_state=checkpoint_state,
            last_error=None,
        )

    def mark_completed(
        self,
        *,
        source_key: str,
        source_channel: str,
        job_key: str,
        region_code: str | None = None,
        tile_id: str | None = None,
        records_collected: int = 0,
        attempts: int = 1,
        checkpoint_state: dict[str, Any] | None = None,
    ) -> CollectionCheckpoint:
        return self.save_progress(
            source_key=source_key,
            source_channel=source_channel,
            job_key=job_key,
            status="completed",
            region_code=region_code,
            cursor_token=None,
            tile_id=tile_id,
            records_collected=records_collected,
            attempts=attempts,
            checkpoint_state=checkpoint_state,
        )

    def mark_failed(
        self,
        *,
        source_key: str,
        source_channel: str,
        job_key: str,
        error: Exception,
        run_id: str | None = None,
        stage_name: str = "stage_1_discovery",
        region_code: str | None = None,
        cursor_token: str | None = None,
        tile_id: str | None = None,
        records_collected: int = 0,
        attempts: int = 1,
        checkpoint_state: dict[str, Any] | None = None,
        payload_context: dict[str, Any] | None = None,
    ) -> CollectionCheckpoint:
        safe_msg = redact_text(str(error))
        cp = self._checkpoints.upsert_checkpoint(
            source_key=source_key,
            source_channel=source_channel,
            job_key=job_key,
            status="failed",
            region_code=region_code,
            cursor_token=cursor_token,
            tile_id=tile_id,
            records_collected=records_collected,
            attempts=attempts,
            checkpoint_state=checkpoint_state,
            last_error=safe_msg,
        )
        self._dlq.record_failure(
            stage_name=stage_name,
            source_key=source_key,
            error_type=type(error).__name__,
            error_message=safe_msg,
            run_id=run_id,
            payload_json=payload_context,
        )
        return cp
