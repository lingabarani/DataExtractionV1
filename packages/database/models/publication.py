"""Stage 6 trusted master publication manifests, outbox, operation ledger, and master models."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import (
    JSON,
    DateTime,
    Float,
    ForeignKey,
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


class PublicationManifest(Base, TimestampMixin):
    """Versioned immutable manifest describing one logical master publication snapshot."""

    __tablename__ = "publication_manifests"
    __table_args__ = (
        UniqueConstraint("publication_version", name="uq_pub_manifest_version"),
        UniqueConstraint("idempotency_key", name="uq_pub_manifest_idem_key"),
        Index("ix_pub_manifest_status", "status"),
        Index("ix_pub_manifest_run_id", "run_id"),
        Index("ix_pub_manifest_snap_sha", "snapshot_sha256"),
        {"schema": DatabaseDomain.PUBLICATION_LEDGER.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    publication_version: Mapped[str] = mapped_column(String(64), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(128), nullable=False)
    run_id: Mapped[str] = mapped_column(String(100), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
    approved_org_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    published_org_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    published_contact_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    snapshot_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    ducklake_snapshot_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    parquet_object_uri: Mapped[str | None] = mapped_column(String(500), nullable=True)
    contacts_parquet_uri: Mapped[str | None] = mapped_column(String(500), nullable=True)
    manifest_object_uri: Mapped[str | None] = mapped_column(String(500), nullable=True)
    manifest_payload_json: Mapped[dict[str, Any]] = mapped_column(
        _JSONType, nullable=False, default=dict
    )
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class MasterCompanyRecord(Base, TimestampMixin):
    """Canonical trusted master record published exclusively from Stage 5 approved entities."""

    __tablename__ = "master_company_records"
    __table_args__ = (
        UniqueConstraint("canonical_org_uuid", name="uq_master_co_canon_org_uuid"),
        UniqueConstraint("canonical_org_id", name="uq_master_co_canon_org_id"),
        Index("ix_master_co_country_state", "country_code", "state_code"),
        Index("ix_master_co_pub_ver", "latest_publication_version"),
        Index("ix_master_co_status", "publication_status"),
        {"schema": DatabaseDomain.PUBLICATION_LEDGER.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    canonical_org_uuid: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.IDENTITY_RESOLUTION.value}.canonical_organizations.id",
            name="fk_master_co_canon_org_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    canonical_org_id: Mapped[str] = mapped_column(String(64), nullable=False)
    latest_manifest_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.PUBLICATION_LEDGER.value}.publication_manifests.id",
            name="fk_master_co_manifest_id",
            ondelete="RESTRICT",
        ),
        nullable=False,
    )
    latest_publication_version: Mapped[str] = mapped_column(String(64), nullable=False)
    canonical_name: Mapped[str] = mapped_column(String(300), nullable=False)
    primary_domain: Mapped[str | None] = mapped_column(String(255), nullable=True)
    normalized_phone: Mapped[str | None] = mapped_column(String(64), nullable=True)
    country_code: Mapped[str | None] = mapped_column(String(8), nullable=True)
    state_code: Mapped[str | None] = mapped_column(String(32), nullable=True)
    city: Mapped[str | None] = mapped_column(String(150), nullable=True)
    postal_code: Mapped[str | None] = mapped_column(String(32), nullable=True)
    primary_industry: Mapped[str | None] = mapped_column(String(150), nullable=True)
    taxonomy_code: Mapped[str | None] = mapped_column(String(32), nullable=True)
    quality_score: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    validation_version: Mapped[str] = mapped_column(String(50), nullable=False, default="5.0.0")
    record_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    approved_contacts_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    publication_status: Mapped[str] = mapped_column(String(32), nullable=False, default="active")
    profile_json: Mapped[dict[str, Any]] = mapped_column(_JSONType, nullable=False, default=dict)
    published_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )


class PublicationOutboxEvent(Base, TimestampMixin):
    """Transactional outbox events tracking sink deliveries and Stage 7 projection triggers."""

    __tablename__ = "publication_outbox"
    __table_args__ = (
        UniqueConstraint("outbox_key", name="uq_pub_outbox_key"),
        Index("ix_pub_outbox_manifest_id", "manifest_id"),
        Index("ix_pub_outbox_status", "status"),
        {"schema": DatabaseDomain.PUBLICATION_LEDGER.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    manifest_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.PUBLICATION_LEDGER.value}.publication_manifests.id",
            name="fk_pub_outbox_manifest_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    outbox_key: Mapped[str] = mapped_column(String(128), nullable=False)
    event_type: Mapped[str] = mapped_column(String(80), nullable=False)
    target_sink: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    payload_json: Mapped[dict[str, Any]] = mapped_column(_JSONType, nullable=False, default=dict)
    dispatched_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class PublicationOperationLedger(Base):
    """Immutable step-by-step publication operation ledger for recovery & reconciliation."""

    __tablename__ = "operation_ledger"
    __table_args__ = (
        UniqueConstraint("operation_key", name="uq_pub_op_ledger_key"),
        Index("ix_pub_op_manifest_id", "manifest_id"),
        Index("ix_pub_op_step_status", "step_name", "status"),
        {"schema": DatabaseDomain.PUBLICATION_LEDGER.value},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    manifest_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            f"{DatabaseDomain.PUBLICATION_LEDGER.value}.publication_manifests.id",
            name="fk_pub_op_manifest_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    operation_key: Mapped[str] = mapped_column(String(128), nullable=False)
    step_name: Mapped[str] = mapped_column(String(80), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    artifact_uri: Mapped[str | None] = mapped_column(String(500), nullable=True)
    checksum_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    details_json: Mapped[dict[str, Any]] = mapped_column(_JSONType, nullable=False, default=dict)
    occurred_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )
