"""Checkpointing, stage run tracking, and dead-letter queue ORM models."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import (
    JSON,
    DateTime,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    Uuid,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from packages.database.base import Base, TimestampMixin
from packages.database.domains import DatabaseDomain

_JSONType = JSON().with_variant(JSONB(), "postgresql")


class CollectionCheckpoint(Base, TimestampMixin):
    """Durable source-isolated checkpoint for resumable Stage 1 & downstream jobs."""

    __tablename__ = "collection_checkpoints"
    __table_args__ = (
        UniqueConstraint("source_key", "job_key", name="uq_collection_checkpoints_source_job"),
        Index("ix_collection_checkpoints_channel_status", "source_channel", "status"),
        {"schema": DatabaseDomain.RAW_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    source_key: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    source_channel: Mapped[str] = mapped_column(String(50), nullable=False, index=True)
    job_key: Mapped[str] = mapped_column(String(255), nullable=False)
    region_code: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)
    cursor_token: Mapped[str | None] = mapped_column(String(500), nullable=True)
    tile_id: Mapped[str | None] = mapped_column(String(120), nullable=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
    records_collected: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    checkpoint_state: Mapped[dict[str, Any]] = mapped_column(_JSONType, nullable=False, default=dict)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class PipelineRun(Base, TimestampMixin):
    """Execution ledger for stage and workflow runs."""

    __tablename__ = "pipeline_runs"
    __table_args__ = (
        UniqueConstraint("run_id", name="uq_pipeline_runs_run_id"),
        {"schema": DatabaseDomain.STAGING_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    run_id: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    stage_name: Mapped[str] = mapped_column(String(80), nullable=False, index=True)
    source_key: Mapped[str | None] = mapped_column(String(100), nullable=True, index=True)
    workflow_id: Mapped[str | None] = mapped_column(String(200), nullable=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="running")
    metrics_json: Mapped[dict[str, Any]] = mapped_column(_JSONType, nullable=False, default=dict)
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class DeadLetterRecord(Base, TimestampMixin):
    """Isolated failure capture for stage replay and error auditing."""

    __tablename__ = "dead_letter_records"
    __table_args__ = (
        Index("ix_dead_letter_stage_status", "stage_name", "status"),
        {"schema": DatabaseDomain.STAGING_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    stage_name: Mapped[str] = mapped_column(String(80), nullable=False, index=True)
    source_key: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    run_id: Mapped[str | None] = mapped_column(String(100), nullable=True, index=True)
    external_record_id: Mapped[str | None] = mapped_column(String(255), nullable=True)
    error_type: Mapped[str] = mapped_column(String(120), nullable=False)
    error_message: Mapped[str] = mapped_column(Text, nullable=False)
    payload_json: Mapped[dict[str, Any]] = mapped_column(_JSONType, nullable=False, default=dict)
    retry_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
