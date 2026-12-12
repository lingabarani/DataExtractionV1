"""Stage 6 cross-store reconciliation verifier across Postgres, Object Storage, and DuckLake."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from packages.agents.stage_6_publication.ducklake_publisher import LakePublisherProtocol
from packages.database.models import MasterCompanyRecord, PublicationManifest
from packages.database.repositories import AuditProvenanceRepository, PublicationRepository
from packages.integrations.s3 import ObjectStoreProtocol


def _extract_object_key(uri: str | None, bucket_name: str) -> str | None:
    if not uri:
        return None
    prefix = f"s3://{bucket_name}/"
    if uri.startswith(prefix):
        return uri[len(prefix) :]
    if uri.startswith("s3://"):
        parts = uri[5:].split("/", 1)
        return parts[1] if len(parts) == 2 else None
    return uri.lstrip("/")


@dataclass(frozen=True)
class ReconciliationReport:
    """Parity verification outcome across database, S3/MinIO Parquet, and DuckLake."""

    manifest_id: UUID
    publication_version: str
    consistent: bool
    postgres_master_count: int
    parquet_orgs_present: bool
    parquet_contacts_present: bool
    manifest_json_present: bool
    ducklake_matched_count: int
    outbox_pending_count: int
    discrepancies: tuple[str, ...]


def reconcile_publication_manifest(
    session: Session,
    *,
    manifest: PublicationManifest,
    object_store: ObjectStoreProtocol,
    ducklake_adapter: LakePublisherProtocol,
    run_id: str | None = None,
) -> ReconciliationReport:
    """Verify full consistency between PostgreSQL master records, S3 objects, and DuckLake."""
    pub_repo = PublicationRepository(session)
    discrepancies: list[str] = []

    expected_ids = list(manifest.manifest_payload_json.get("canonical_org_ids", []))
    master_rows = list(
        session.scalars(
            select(MasterCompanyRecord).where(
                MasterCompanyRecord.canonical_org_id.in_(expected_ids)
            )
        ).all()
    ) if expected_ids else []
    master_by_id = {m.canonical_org_id: m for m in master_rows}

    if len(master_by_id) != len(expected_ids):
        discrepancies.append(
            f"postgres_master_count_mismatch:expected={len(expected_ids)}:actual={len(master_by_id)}"
        )

    orgs_key = _extract_object_key(manifest.parquet_object_uri, object_store.bucket_name)
    contacts_key = _extract_object_key(manifest.contacts_parquet_uri, object_store.bucket_name)
    manifest_key = _extract_object_key(manifest.manifest_object_uri, object_store.bucket_name)

    parquet_orgs_ok = bool(orgs_key and object_store.object_exists(orgs_key))
    parquet_contacts_ok = bool(contacts_key and object_store.object_exists(contacts_key))
    manifest_json_ok = bool(manifest_key and object_store.object_exists(manifest_key))

    if not parquet_orgs_ok:
        discrepancies.append("missing_parquet_orgs_object")
    if not parquet_contacts_ok:
        discrepancies.append("missing_parquet_contacts_object")
    if not manifest_json_ok:
        discrepancies.append("missing_manifest_json_object")
    elif manifest_key is not None:
        raw_manifest = json.loads(object_store.get_bytes(manifest_key).decode("utf-8"))
        if raw_manifest.get("snapshot_sha256") != manifest.snapshot_sha256:
            discrepancies.append("manifest_snapshot_sha256_mismatch")

    lake_hashes = ducklake_adapter.fetch_published_org_hashes(expected_ids)
    matched_lake = 0
    for cid in expected_ids:
        pg_row = master_by_id.get(cid)
        if pg_row is not None and lake_hashes.get(cid) == pg_row.record_sha256:
            matched_lake += 1
    if matched_lake != len(expected_ids):
        discrepancies.append(
            f"ducklake_parity_mismatch:expected={len(expected_ids)}:matched={matched_lake}"
        )

    outbox_events = pub_repo.list_outbox_for_manifest(manifest.id)
    pending_outbox = [
        ev for ev in outbox_events if ev.target_sink != "downstream_stage7" and ev.status != "dispatched"
    ]
    if pending_outbox:
        discrepancies.append(f"undispatched_outbox_events:{len(pending_outbox)}")

    consistent = len(discrepancies) == 0
    op_checksum = hashlib.sha256(
        f"{manifest.id}:{consistent}:{len(discrepancies)}".encode("utf-8")
    ).hexdigest()
    pub_repo.record_operation(
        manifest_id=manifest.id,
        operation_key=f"reconcile:{manifest.id}:{run_id or manifest.run_id}",
        step_name="reconcile",
        status="reconciled" if consistent else "failed",
        checksum_sha256=op_checksum,
        details_json={"consistent": consistent, "discrepancies": discrepancies},
    )
    AuditProvenanceRepository(session).record_event(
        actor="stage_6_publication",
        action="publication_reconciled" if consistent else "publication_reconciliation_drift",
        resource_type="publication_manifest",
        resource_id=str(manifest.id),
        correlation_id=run_id or manifest.run_id,
        metadata_json={"consistent": consistent, "discrepancies": discrepancies},
    )
    return ReconciliationReport(
        manifest_id=manifest.id,
        publication_version=manifest.publication_version,
        consistent=consistent,
        postgres_master_count=len(master_by_id),
        parquet_orgs_present=parquet_orgs_ok,
        parquet_contacts_present=parquet_contacts_ok,
        manifest_json_present=manifest_json_ok,
        ducklake_matched_count=matched_lake,
        outbox_pending_count=len(pending_outbox),
        discrepancies=tuple(discrepancies),
    )
