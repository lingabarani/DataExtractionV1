"""End-to-end Stage 6 Trusted Master Publication with outbox, ledger, idempotency & recovery."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import UUID

from sqlalchemy.orm import Session

from packages.agents.stage_6_publication.ducklake_publisher import (
    DuckLakePublicationAdapter,
    LakePublisherProtocol,
)
from packages.agents.stage_6_publication.reconciler import (
    ReconciliationReport,
    reconcile_publication_manifest,
)
from packages.core.exceptions import PublicationError
from packages.core.logging import get_logger
from packages.database.repositories import AuditProvenanceRepository, PublicationRepository
from packages.integrations.s3 import ObjectStoreProtocol, build_object_store
from packages.services.publication import (
    build_approved_snapshot_bundle,
    serialize_contacts_parquet,
    serialize_orgs_parquet,
)

STAGE6_PUBLICATION_VERSION = "6.0.0"

_logger = get_logger("packages.agents.stage_6_publication.pipeline")


@dataclass(frozen=True)
class Stage6PublicationSummary:
    """Summary metrics emitted by Stage 6 master publication."""

    run_id: str
    manifest_id: UUID | None
    publication_version: str | None
    idempotency_key: str | None
    idempotent_replay: bool
    resumed_from_partial: bool
    approved_org_count: int
    published_org_count: int
    published_contact_count: int
    ducklake_snapshot_id: int | None
    parquet_object_uri: str | None
    manifest_object_uri: str | None
    reconciled: bool


class Stage6PublicationService:
    """Publishes only Stage 5 approved entities across Postgres, S3/MinIO Parquet, and DuckLake."""

    def __init__(
        self,
        *,
        object_store: ObjectStoreProtocol | None = None,
        ducklake_adapter: LakePublisherProtocol | None = None,
    ) -> None:
        self._object_store = object_store
        self._ducklake = ducklake_adapter or DuckLakePublicationAdapter()

    def _get_object_store(self) -> ObjectStoreProtocol:
        if self._object_store is None:
            self._object_store = build_object_store()
        return self._object_store

    def publish_trusted_master(
        self,
        session: Session,
        *,
        run_id: str,
        canonical_org_uuids: list[UUID] | None = None,
        limit: int = 500,
        idempotency_key: str | None = None,
        publication_version: str | None = None,
        fail_on_step: str | None = None,
    ) -> Stage6PublicationSummary:
        """Execute idempotent, partial-failure-resumable Stage 6 publication."""
        bundle = build_approved_snapshot_bundle(
            session,
            canonical_org_uuids=canonical_org_uuids,
            limit=limit,
        )
        if not bundle.organizations:
            _logger.info(
                "Stage 6 found zero Stage 5 approved organizations to publish",
                extra={"correlation_id": run_id},
            )
            return Stage6PublicationSummary(
                run_id=run_id,
                manifest_id=None,
                publication_version=None,
                idempotency_key=idempotency_key,
                idempotent_replay=False,
                resumed_from_partial=False,
                approved_org_count=0,
                published_org_count=0,
                published_contact_count=0,
                ducklake_snapshot_id=None,
                parquet_object_uri=None,
                manifest_object_uri=None,
                reconciled=True,
            )

        effective_idem_key = idempotency_key or hashlib.sha256(
            f"stage6:{bundle.snapshot_sha256}".encode("utf-8")
        ).hexdigest()
        ts_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        effective_version = publication_version or f"v{ts_tag}-{bundle.snapshot_sha256[:8]}"

        pub_repo = PublicationRepository(session)
        audit_repo = AuditProvenanceRepository(session)

        manifest_payload = {
            "publication_version": effective_version,
            "snapshot_sha256": bundle.snapshot_sha256,
            "approved_org_count": len(bundle.organizations),
            "approved_contact_count": len(bundle.contacts),
            "canonical_org_ids": [o.canonical_org_id for o in bundle.organizations],
        }
        manifest, created = pub_repo.create_or_get_manifest(
            publication_version=effective_version,
            idempotency_key=effective_idem_key,
            run_id=run_id,
            approved_org_count=len(bundle.organizations),
            snapshot_sha256=bundle.snapshot_sha256,
            manifest_payload_json=manifest_payload,
        )

        if not created and manifest.status == "completed":
            _logger.info(
                "Stage 6 idempotent replay returned existing completed manifest",
                extra={
                    "correlation_id": run_id,
                    "metadata": {
                        "manifest_id": str(manifest.id),
                        "publication_version": manifest.publication_version,
                    },
                },
            )
            return Stage6PublicationSummary(
                run_id=run_id,
                manifest_id=manifest.id,
                publication_version=manifest.publication_version,
                idempotency_key=manifest.idempotency_key,
                idempotent_replay=True,
                resumed_from_partial=False,
                approved_org_count=manifest.approved_org_count,
                published_org_count=manifest.published_org_count,
                published_contact_count=manifest.published_contact_count,
                ducklake_snapshot_id=manifest.ducklake_snapshot_id,
                parquet_object_uri=manifest.parquet_object_uri,
                manifest_object_uri=manifest.manifest_object_uri,
                reconciled=True,
            )

        resumed = not created and manifest.status in {"partial_failed", "in_progress", "pending"}
        effective_version = manifest.publication_version
        pub_repo.mark_manifest_status(manifest, status="in_progress", error_message=None)

        outbox_orgs = pub_repo.enqueue_outbox_event(
            manifest_id=manifest.id,
            outbox_key=f"{manifest.id}:object_storage:orgs",
            event_type="master_snapshot_parquet",
            target_sink="object_storage",
            payload_json={"publication_version": effective_version},
        )
        outbox_contacts = pub_repo.enqueue_outbox_event(
            manifest_id=manifest.id,
            outbox_key=f"{manifest.id}:object_storage:contacts",
            event_type="contacts_parquet",
            target_sink="object_storage",
            payload_json={"publication_version": effective_version},
        )
        outbox_ducklake = pub_repo.enqueue_outbox_event(
            manifest_id=manifest.id,
            outbox_key=f"{manifest.id}:ducklake:commit",
            event_type="ducklake_commit",
            target_sink="ducklake",
            payload_json={"publication_version": effective_version},
        )
        outbox_manifest = pub_repo.enqueue_outbox_event(
            manifest_id=manifest.id,
            outbox_key=f"{manifest.id}:object_storage:manifest",
            event_type="manifest_json",
            target_sink="object_storage",
            payload_json={"publication_version": effective_version},
        )
        pub_repo.enqueue_outbox_event(
            manifest_id=manifest.id,
            outbox_key=f"{manifest.id}:downstream_stage7:ready",
            event_type="stage7_projection_ready",
            target_sink="downstream_stage7",
            payload_json={
                "publication_version": effective_version,
                "canonical_org_ids": [o.canonical_org_id for o in bundle.organizations],
            },
        )

        store = self._get_object_store()

        try:
            # Step 1: Upsert MasterCompanyRecords (preserving canonical_org_uuid & canonical_org_id)
            if not pub_repo.has_succeeded_step(manifest.id, "upsert_master_companies"):
                if fail_on_step == "upsert_master_companies":
                    raise PublicationError("Injected failure at upsert_master_companies")
                for org_snap in bundle.organizations:
                    pub_repo.upsert_master_record(
                        canonical_org_uuid=org_snap.canonical_org_uuid,
                        canonical_org_id=org_snap.canonical_org_id,
                        manifest_id=manifest.id,
                        publication_version=effective_version,
                        canonical_name=org_snap.canonical_name,
                        primary_domain=org_snap.primary_domain,
                        normalized_phone=org_snap.normalized_phone,
                        country_code=org_snap.country_code,
                        state_code=org_snap.state_code,
                        city=org_snap.city,
                        postal_code=org_snap.postal_code,
                        primary_industry=org_snap.primary_industry,
                        taxonomy_code=org_snap.taxonomy_code,
                        quality_score=org_snap.quality_score,
                        validation_version=org_snap.validation_version,
                        record_sha256=org_snap.record_sha256,
                        approved_contacts_count=len(org_snap.contacts),
                        profile_json={
                            "source_keys": list(org_snap.source_keys),
                            "contacts": [
                                {
                                    "contact_type": c.contact_type,
                                    "normalized_value": c.normalized_value,
                                    "normalized_role": c.normalized_role,
                                    "department": c.department,
                                    "validation_status": c.validation_status,
                                }
                                for c in org_snap.contacts
                            ],
                        },
                    )
                pub_repo.record_operation(
                    manifest_id=manifest.id,
                    operation_key=f"{manifest.id}:upsert_master_companies",
                    step_name="upsert_master_companies",
                    status="succeeded",
                    checksum_sha256=bundle.snapshot_sha256,
                    details_json={"count": len(bundle.organizations)},
                )
                session.commit()

            # Step 2: Upload Master Organizations Parquet
            if not pub_repo.has_succeeded_step(manifest.id, "write_parquet_orgs"):
                if fail_on_step == "write_parquet_orgs":
                    raise PublicationError("Injected failure at write_parquet_orgs")
                store.ensure_bucket()
                org_bytes = serialize_orgs_parquet(bundle, publication_version=effective_version)
                org_sha = hashlib.sha256(org_bytes).hexdigest()
                org_key = f"published/master/{effective_version}/organizations.parquet"
                org_uri = store.put_bytes(
                    org_key,
                    org_bytes,
                    content_type="application/vnd.apache.parquet",
                )
                pub_repo.mark_manifest_status(manifest, status="in_progress", parquet_object_uri=org_uri)
                pub_repo.mark_outbox_dispatched(outbox_orgs, payload_update={"uri": org_uri})
                pub_repo.record_operation(
                    manifest_id=manifest.id,
                    operation_key=f"{manifest.id}:write_parquet_orgs",
                    step_name="write_parquet_orgs",
                    status="succeeded",
                    artifact_uri=org_uri,
                    checksum_sha256=org_sha,
                )
                session.commit()

            # Step 3: Upload Master Contacts Parquet
            if not pub_repo.has_succeeded_step(manifest.id, "write_parquet_contacts"):
                if fail_on_step == "write_parquet_contacts":
                    raise PublicationError("Injected failure at write_parquet_contacts")
                store.ensure_bucket()
                contact_bytes = serialize_contacts_parquet(
                    bundle, publication_version=effective_version
                )
                contact_sha = hashlib.sha256(contact_bytes).hexdigest()
                contact_key = f"published/master/{effective_version}/contacts.parquet"
                contact_uri = store.put_bytes(
                    contact_key,
                    contact_bytes,
                    content_type="application/vnd.apache.parquet",
                )
                pub_repo.mark_manifest_status(
                    manifest, status="in_progress", contacts_parquet_uri=contact_uri
                )
                pub_repo.mark_outbox_dispatched(
                    outbox_contacts, payload_update={"uri": contact_uri}
                )
                pub_repo.record_operation(
                    manifest_id=manifest.id,
                    operation_key=f"{manifest.id}:write_parquet_contacts",
                    step_name="write_parquet_contacts",
                    status="succeeded",
                    artifact_uri=contact_uri,
                    checksum_sha256=contact_sha,
                )
                session.commit()

            # Step 4: Commit curated snapshot into DuckLake
            if not pub_repo.has_succeeded_step(manifest.id, "commit_ducklake"):
                if fail_on_step == "commit_ducklake":
                    raise PublicationError("Injected failure at commit_ducklake")
                lake_res = self._ducklake.publish_bundle(
                    bundle,
                    publication_version=effective_version,
                )
                pub_repo.mark_manifest_status(
                    manifest,
                    status="in_progress",
                    ducklake_snapshot_id=lake_res.snapshot_id,
                )
                pub_repo.mark_outbox_dispatched(
                    outbox_ducklake, payload_update={"snapshot_id": lake_res.snapshot_id}
                )
                pub_repo.record_operation(
                    manifest_id=manifest.id,
                    operation_key=f"{manifest.id}:commit_ducklake",
                    step_name="commit_ducklake",
                    status="succeeded",
                    artifact_uri=lake_res.catalog_path,
                    details_json={
                        "snapshot_id": lake_res.snapshot_id,
                        "org_rows_written": lake_res.org_rows_written,
                        "contact_rows_written": lake_res.contact_rows_written,
                    },
                )
                session.commit()

            # Step 5: Upload immutable manifest JSON
            if not pub_repo.has_succeeded_step(manifest.id, "upload_manifest"):
                if fail_on_step == "upload_manifest":
                    raise PublicationError("Injected failure at upload_manifest")
                store.ensure_bucket()
                manifest_doc = {
                    "manifest_id": str(manifest.id),
                    "publication_version": effective_version,
                    "idempotency_key": manifest.idempotency_key,
                    "snapshot_sha256": manifest.snapshot_sha256,
                    "ducklake_snapshot_id": manifest.ducklake_snapshot_id,
                    "parquet_object_uri": manifest.parquet_object_uri,
                    "contacts_parquet_uri": manifest.contacts_parquet_uri,
                    "approved_org_count": len(bundle.organizations),
                    "published_contact_count": len(bundle.contacts),
                    "canonical_org_ids": [o.canonical_org_id for o in bundle.organizations],
                    "published_at": datetime.now(timezone.utc).isoformat(),
                }
                manifest_bytes = json.dumps(manifest_doc, indent=2, sort_keys=True).encode("utf-8")
                manifest_sha = hashlib.sha256(manifest_bytes).hexdigest()
                manifest_key = f"published/master/{effective_version}/manifest.json"
                manifest_uri = store.put_bytes(
                    manifest_key,
                    manifest_bytes,
                    content_type="application/json",
                )
                pub_repo.mark_manifest_status(
                    manifest, status="in_progress", manifest_object_uri=manifest_uri
                )
                pub_repo.mark_outbox_dispatched(
                    outbox_manifest, payload_update={"uri": manifest_uri}
                )
                pub_repo.record_operation(
                    manifest_id=manifest.id,
                    operation_key=f"{manifest.id}:upload_manifest",
                    step_name="upload_manifest",
                    status="succeeded",
                    artifact_uri=manifest_uri,
                    checksum_sha256=manifest_sha,
                )
                session.commit()

        except Exception as exc:
            err_msg = str(exc)
            pub_repo.mark_manifest_status(
                manifest,
                status="partial_failed",
                error_message=err_msg,
            )
            pub_repo.record_operation(
                manifest_id=manifest.id,
                operation_key=f"{manifest.id}:failure:{run_id}",
                step_name="partial_failure",
                status="failed",
                details_json={"error": err_msg},
            )
            for ob in (outbox_orgs, outbox_contacts, outbox_ducklake, outbox_manifest):
                if ob.status != "dispatched":
                    pub_repo.mark_outbox_failed(ob, error=err_msg)
            audit_repo.record_event(
                actor="stage_6_publication",
                action="publication_partial_failure",
                resource_type="publication_manifest",
                resource_id=str(manifest.id),
                correlation_id=run_id,
                metadata_json={"error": err_msg},
            )
            session.commit()
            raise PublicationError(err_msg) from exc

        pub_repo.mark_manifest_status(
            manifest,
            status="completed",
            published_org_count=len(bundle.organizations),
            published_contact_count=len(bundle.contacts),
            error_message=None,
        )

        rec_report = reconcile_publication_manifest(
            session,
            manifest=manifest,
            object_store=store,
            ducklake_adapter=self._ducklake,
            run_id=run_id,
        )
        audit_repo.record_event(
            actor="stage_6_publication",
            action="publication_completed",
            resource_type="publication_manifest",
            resource_id=str(manifest.id),
            correlation_id=run_id,
            metadata_json={
                "publication_version": manifest.publication_version,
                "published_org_count": manifest.published_org_count,
                "published_contact_count": manifest.published_contact_count,
                "reconciled": rec_report.consistent,
            },
        )
        _logger.info(
            "Stage 6 trusted master publication completed",
            extra={
                "correlation_id": run_id,
                "metadata": {
                    "publication_version": manifest.publication_version,
                    "published_org_count": manifest.published_org_count,
                    "resumed_from_partial": resumed,
                    "reconciled": rec_report.consistent,
                },
            },
        )
        return Stage6PublicationSummary(
            run_id=run_id,
            manifest_id=manifest.id,
            publication_version=manifest.publication_version,
            idempotency_key=manifest.idempotency_key,
            idempotent_replay=False,
            resumed_from_partial=resumed,
            approved_org_count=manifest.approved_org_count,
            published_org_count=manifest.published_org_count,
            published_contact_count=manifest.published_contact_count,
            ducklake_snapshot_id=manifest.ducklake_snapshot_id,
            parquet_object_uri=manifest.parquet_object_uri,
            manifest_object_uri=manifest.manifest_object_uri,
            reconciled=rec_report.consistent,
        )

    def reconcile_version(
        self,
        session: Session,
        *,
        publication_version: str,
        run_id: str | None = None,
    ) -> ReconciliationReport:
        """Run parity reconciliation for an existing publication version."""
        manifest = PublicationRepository(session).get_by_version(publication_version)
        if manifest is None:
            raise PublicationError(f"Unknown publication version: {publication_version}")
        return reconcile_publication_manifest(
            session,
            manifest=manifest,
            object_store=self._get_object_store(),
            ducklake_adapter=self._ducklake,
            run_id=run_id,
        )
