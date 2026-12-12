"""Repositories for checkpoints, pipeline runs, and dead-letter records."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from sqlalchemy import select

from packages.database.models.checkpoint import (
    CollectionCheckpoint,
    DeadLetterRecord,
    PipelineRun,
)
from packages.database.repositories.base import BaseRepository


class CheckpointRepository(BaseRepository[CollectionCheckpoint]):
    """Durable source-isolated checkpoint persistence."""

    model = CollectionCheckpoint

    def get_checkpoint(self, *, source_key: str, job_key: str) -> CollectionCheckpoint | None:
        stmt = select(CollectionCheckpoint).where(
            CollectionCheckpoint.source_key == source_key,
            CollectionCheckpoint.job_key == job_key,
        )
        return self.session.scalar(stmt)

    def upsert_checkpoint(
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
        last_error: str | None = None,
    ) -> CollectionCheckpoint:
        existing = self.get_checkpoint(source_key=source_key, job_key=job_key)
        completed_at = datetime.now(timezone.utc) if status == "completed" else None
        if existing is not None:
            existing.source_channel = source_channel
            existing.region_code = region_code
            existing.cursor_token = cursor_token
            existing.tile_id = tile_id
            existing.status = status
            existing.records_collected = records_collected
            existing.attempts = attempts
            existing.checkpoint_state = dict(checkpoint_state or {})
            existing.last_error = last_error
            if completed_at is not None:
                existing.completed_at = completed_at
            self.session.flush()
            return existing

        checkpoint = CollectionCheckpoint(
            source_key=source_key,
            source_channel=source_channel,
            job_key=job_key,
            region_code=region_code,
            cursor_token=cursor_token,
            tile_id=tile_id,
            status=status,
            records_collected=records_collected,
            attempts=attempts,
            checkpoint_state=dict(checkpoint_state or {}),
            last_error=last_error,
            completed_at=completed_at,
        )
        return self.add(checkpoint)

    def list_by_channel(self, source_channel: str, *, status: str | None = None) -> list[CollectionCheckpoint]:
        stmt = select(CollectionCheckpoint).where(CollectionCheckpoint.source_channel == source_channel)
        if status is not None:
            stmt = stmt.where(CollectionCheckpoint.status == status)
        stmt = stmt.order_by(CollectionCheckpoint.updated_at.desc())
        return list(self.session.scalars(stmt).all())


class PipelineRunRepository(BaseRepository[PipelineRun]):
    """Tracks stage execution runs across Temporal workflows."""

    model = PipelineRun

    def get_by_run_id(self, run_id: str) -> PipelineRun | None:
        stmt = select(PipelineRun).where(PipelineRun.run_id == run_id)
        return self.session.scalar(stmt)

    def start_run(
        self,
        *,
        run_id: str,
        stage_name: str,
        source_key: str | None = None,
        workflow_id: str | None = None,
        metrics_json: dict[str, Any] | None = None,
    ) -> PipelineRun:
        existing = self.get_by_run_id(run_id)
        if existing is not None:
            return existing
        run = PipelineRun(
            run_id=run_id,
            stage_name=stage_name,
            source_key=source_key,
            workflow_id=workflow_id,
            status="running",
            metrics_json=dict(metrics_json or {}),
        )
        return self.add(run)

    def finish_run(
        self,
        *,
        run_id: str,
        status: str,
        metrics_json: dict[str, Any] | None = None,
    ) -> PipelineRun:
        run = self.get_by_run_id(run_id)
        if run is None:
            raise ValueError(f"Unknown pipeline run_id={run_id!r}")
        run.status = status
        run.completed_at = datetime.now(timezone.utc)
        if metrics_json is not None:
            run.metrics_json = dict(metrics_json)
        self.session.flush()
        return run


class DeadLetterRepository(BaseRepository[DeadLetterRecord]):
    """Persists and replays stage/source failures."""

    model = DeadLetterRecord

    def record_failure(
        self,
        *,
        stage_name: str,
        source_key: str,
        error_type: str,
        error_message: str,
        run_id: str | None = None,
        external_record_id: str | None = None,
        payload_json: dict[str, Any] | None = None,
    ) -> DeadLetterRecord:
        dlq = DeadLetterRecord(
            stage_name=stage_name,
            source_key=source_key,
            run_id=run_id,
            external_record_id=external_record_id,
            error_type=error_type,
            error_message=error_message,
            payload_json=dict(payload_json or {}),
            retry_count=0,
            status="pending",
        )
        return self.add(dlq)
