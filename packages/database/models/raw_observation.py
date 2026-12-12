"""Immutable raw observation ORM model preserving source-isolated evidence."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import (
    JSON,
    DateTime,
    ForeignKey,
    Index,
    String,
    UniqueConstraint,
    Uuid,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from packages.database.base import Base
from packages.database.domains import DatabaseDomain

_JSONType = JSON().with_variant(JSONB(), "postgresql")


class RawObservation(Base):
    """Append-only raw extraction payload isolated by source channel."""

    __tablename__ = "raw_observations"
    __table_args__ = (
        UniqueConstraint(
            "source_key",
            "external_record_id",
            "payload_sha256",
            name="uq_raw_observations_source_ext_hash",
        ),
        Index("ix_raw_observations_channel_collected", "source_channel", "collected_at"),
        {"schema": DatabaseDomain.RAW_EXTRACTION.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    source_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(f"{DatabaseDomain.SOURCE_REGISTRY.value}.sources.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    source_key: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    source_channel: Mapped[str] = mapped_column(String(50), nullable=False, index=True)
    run_id: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    external_record_id: Mapped[str] = mapped_column(String(255), nullable=False)
    country_code: Mapped[str | None] = mapped_column(String(8), nullable=True, index=True)
    state_code: Mapped[str | None] = mapped_column(String(32), nullable=True, index=True)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    payload_json: Mapped[dict[str, Any]] = mapped_column(_JSONType, nullable=False)
    raw_storage_uri: Mapped[str | None] = mapped_column(String(500), nullable=True)
    collected_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )
