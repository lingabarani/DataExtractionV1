"""Repository for Stage 6 manifests, trusted master records, outbox, and operation ledger."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from sqlalchemy import select

from packages.database.models.publication import (
    MasterCompanyRecord,
    PublicationManifest,
    PublicationOperationLedger,
    PublicationOutboxEvent,
)
from packages.database.repositories.base import BaseRepository


class PublicationRepository(BaseRepository[PublicationManifest]):
    """Manages idempotent publication manifests, master records, outbox events, and ledger."""

    model = PublicationManifest

    def get_by_idempotency_key(self, idempotency_key: str) -> PublicationManifest | None:
        stmt = select(PublicationManifest).where(
            PublicationManifest.idempotency_key == idempotency_key
        )
        return self.session.scalar(stmt)

    def get_by_version(self, publication_version: str) -> PublicationManifest | None:
        stmt = select(PublicationManifest).where(
            PublicationManifest.publication_version == publication_version
        )
        return self.session.scalar(stmt)

    def get_latest_completed(self) -> PublicationManifest | None:
        stmt = (
            select(PublicationManifest)
            .where(PublicationManifest.status == "completed")
            .order_by(PublicationManifest.created_at.desc())
            .limit(1)
        )
        return self.session.scalar(stmt)

    def create_or_get_manifest(
        self,
        *,
        publication_version: str,
        idempotency_key: str,
        run_id: str,
        approved_org_count: int,
        snapshot_sha256: str,
        manifest_payload_json: dict[str, Any],
    ) -> tuple[PublicationManifest, bool]:
        existing = self.get_by_idempotency_key(idempotency_key)
        if existing is not None:
            return existing, False

        row = PublicationManifest(
            publication_version=publication_version,
            idempotency_key=idempotency_key,
            run_id=run_id,
            status="pending",
            approved_org_count=approved_org_count,
            published_org_count=0,
            published_contact_count=0,
            snapshot_sha256=snapshot_sha256,
            manifest_payload_json=dict(manifest_payload_json),
        )
        return self.add(row), True

    def mark_manifest_status(
        self,
        manifest: PublicationManifest,
        *,
        status: str,
        published_org_count: int | None = None,
        published_contact_count: int | None = None,
        ducklake_snapshot_id: int | None = None,
        parquet_object_uri: str | None = None,
        contacts_parquet_uri: str | None = None,
        manifest_object_uri: str | None = None,
        error_message: str | None = None,
    ) -> PublicationManifest:
        manifest.status = status
        if published_org_count is not None:
            manifest.published_org_count = published_org_count
        if published_contact_count is not None:
            manifest.published_contact_count = published_contact_count
        if ducklake_snapshot_id is not None:
            manifest.ducklake_snapshot_id = ducklake_snapshot_id
        if parquet_object_uri is not None:
            manifest.parquet_object_uri = parquet_object_uri
        if contacts_parquet_uri is not None:
            manifest.contacts_parquet_uri = contacts_parquet_uri
        if manifest_object_uri is not None:
            manifest.manifest_object_uri = manifest_object_uri
        manifest.error_message = error_message
        if status == "completed":
            manifest.completed_at = datetime.now(timezone.utc)
        self.session.flush()
        return manifest

    def upsert_master_record(
        self,
        *,
        canonical_org_uuid: UUID,
        canonical_org_id: str,
        manifest_id: UUID,
        publication_version: str,
        canonical_name: str,
        primary_domain: str | None,
        normalized_phone: str | None,
        country_code: str | None,
        state_code: str | None,
        city: str | None,
        postal_code: str | None,
        primary_industry: str | None,
        taxonomy_code: str | None,
        quality_score: float,
        validation_version: str,
        record_sha256: str,
        approved_contacts_count: int,
        profile_json: dict[str, Any],
    ) -> MasterCompanyRecord:
        existing = self.session.scalar(
            select(MasterCompanyRecord).where(
                MasterCompanyRecord.canonical_org_uuid == canonical_org_uuid
            )
        )
        now = datetime.now(timezone.utc)
        if existing is not None:
            existing.canonical_org_id = canonical_org_id
            existing.latest_manifest_id = manifest_id
            existing.latest_publication_version = publication_version
            existing.canonical_name = canonical_name
            existing.primary_domain = primary_domain
            existing.normalized_phone = normalized_phone
            existing.country_code = country_code
            existing.state_code = state_code
            existing.city = city
            existing.postal_code = postal_code
            existing.primary_industry = primary_industry
            existing.taxonomy_code = taxonomy_code
            existing.quality_score = quality_score
            existing.validation_version = validation_version
            existing.record_sha256 = record_sha256
            existing.approved_contacts_count = approved_contacts_count
            existing.publication_status = "active"
            existing.profile_json = dict(profile_json)
            existing.published_at = now
            self.session.flush()
            return existing

        row = MasterCompanyRecord(
            canonical_org_uuid=canonical_org_uuid,
            canonical_org_id=canonical_org_id,
            latest_manifest_id=manifest_id,
            latest_publication_version=publication_version,
            canonical_name=canonical_name,
            primary_domain=primary_domain,
            normalized_phone=normalized_phone,
            country_code=country_code,
            state_code=state_code,
            city=city,
            postal_code=postal_code,
            primary_industry=primary_industry,
            taxonomy_code=taxonomy_code,
            quality_score=quality_score,
            validation_version=validation_version,
            record_sha256=record_sha256,
            approved_contacts_count=approved_contacts_count,
            publication_status="active",
            profile_json=dict(profile_json),
            published_at=now,
        )
        self.session.add(row)
        self.session.flush()
        return row

    def list_master_records(
        self,
        *,
        canonical_org_uuids: list[UUID] | None = None,
        limit: int = 500,
    ) -> list[MasterCompanyRecord]:
        stmt = select(MasterCompanyRecord).where(MasterCompanyRecord.publication_status == "active")
        if canonical_org_uuids is not None:
            if not canonical_org_uuids:
                return []
            stmt = stmt.where(MasterCompanyRecord.canonical_org_uuid.in_(canonical_org_uuids))
        stmt = stmt.order_by(MasterCompanyRecord.canonical_org_id.asc()).limit(limit)
        return list(self.session.scalars(stmt).all())

    def enqueue_outbox_event(
        self,
        *,
        manifest_id: UUID,
        outbox_key: str,
        event_type: str,
        target_sink: str,
        payload_json: dict[str, Any],
    ) -> PublicationOutboxEvent:
        existing = self.session.scalar(
            select(PublicationOutboxEvent).where(PublicationOutboxEvent.outbox_key == outbox_key)
        )
        if existing is not None:
            return existing

        row = PublicationOutboxEvent(
            manifest_id=manifest_id,
            outbox_key=outbox_key,
            event_type=event_type,
            target_sink=target_sink,
            status="pending",
            attempt_count=0,
            payload_json=dict(payload_json),
        )
        self.session.add(row)
        self.session.flush()
        return row

    def mark_outbox_dispatched(
        self,
        event: PublicationOutboxEvent,
        *,
        payload_update: dict[str, Any] | None = None,
    ) -> PublicationOutboxEvent:
        event.status = "dispatched"
        event.attempt_count += 1
        event.last_error = None
        event.dispatched_at = datetime.now(timezone.utc)
        if payload_update:
            merged = dict(event.payload_json)
            merged.update(payload_update)
            event.payload_json = merged
        self.session.flush()
        return event

    def mark_outbox_failed(
        self,
        event: PublicationOutboxEvent,
        *,
        error: str,
    ) -> PublicationOutboxEvent:
        event.status = "failed"
        event.attempt_count += 1
        event.last_error = error
        self.session.flush()
        return event

    def list_outbox_for_manifest(self, manifest_id: UUID) -> list[PublicationOutboxEvent]:
        stmt = (
            select(PublicationOutboxEvent)
            .where(PublicationOutboxEvent.manifest_id == manifest_id)
            .order_by(PublicationOutboxEvent.created_at.asc())
        )
        return list(self.session.scalars(stmt).all())

    def record_operation(
        self,
        *,
        manifest_id: UUID,
        operation_key: str,
        step_name: str,
        status: str,
        artifact_uri: str | None = None,
        checksum_sha256: str | None = None,
        details_json: dict[str, Any] | None = None,
    ) -> PublicationOperationLedger:
        existing = self.session.scalar(
            select(PublicationOperationLedger).where(
                PublicationOperationLedger.operation_key == operation_key
            )
        )
        now = datetime.now(timezone.utc)
        if existing is not None:
            existing.status = status
            existing.artifact_uri = artifact_uri or existing.artifact_uri
            existing.checksum_sha256 = checksum_sha256 or existing.checksum_sha256
            if details_json is not None:
                existing.details_json = dict(details_json)
            existing.occurred_at = now
            self.session.flush()
            return existing

        row = PublicationOperationLedger(
            manifest_id=manifest_id,
            operation_key=operation_key,
            step_name=step_name,
            status=status,
            artifact_uri=artifact_uri,
            checksum_sha256=checksum_sha256,
            details_json=dict(details_json or {}),
            occurred_at=now,
        )
        self.session.add(row)
        self.session.flush()
        return row

    def has_succeeded_step(self, manifest_id: UUID, step_name: str) -> bool:
        stmt = select(PublicationOperationLedger.id).where(
            PublicationOperationLedger.manifest_id == manifest_id,
            PublicationOperationLedger.step_name == step_name,
            PublicationOperationLedger.status == "succeeded",
        )
        return self.session.scalar(stmt) is not None

    def list_operations_for_manifest(
        self,
        manifest_id: UUID,
    ) -> list[PublicationOperationLedger]:
        stmt = (
            select(PublicationOperationLedger)
            .where(PublicationOperationLedger.manifest_id == manifest_id)
            .order_by(PublicationOperationLedger.occurred_at.asc())
        )
        return list(self.session.scalars(stmt).all())
