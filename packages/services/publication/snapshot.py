"""Stage 6 approved snapshot builder and PyArrow Parquet serializer."""

from __future__ import annotations

import hashlib
import io
import json
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import select
from sqlalchemy.orm import Session

from packages.database.models import (
    BusinessContact,
    CanonicalOrganization,
    OrganizationSourceLink,
    ValidationResult,
)


@dataclass(frozen=True)
class ApprovedContactSnapshot:
    """Sanitized verified business contact ready for trusted publication."""

    contact_id: str
    canonical_org_id: str
    contact_type: str
    normalized_value: str
    normalized_role: str | None
    department: str | None
    seniority_level: str | None
    is_role_based: bool
    validation_status: str
    confidence_score: float


@dataclass(frozen=True)
class ApprovedOrgSnapshot:
    """Single canonical organization frozen from Stage 5 approved validation."""

    canonical_org_uuid: UUID
    canonical_org_id: str
    canonical_name: str
    primary_domain: str | None
    normalized_phone: str | None
    country_code: str | None
    state_code: str | None
    city: str | None
    postal_code: str | None
    primary_industry: str | None
    taxonomy_code: str | None
    quality_score: float
    validation_version: str
    source_keys: tuple[str, ...]
    contacts: tuple[ApprovedContactSnapshot, ...]
    record_sha256: str


@dataclass(frozen=True)
class MasterSnapshotBundle:
    """Deterministic frozen snapshot of all Stage 5 approved entities and contacts."""

    organizations: tuple[ApprovedOrgSnapshot, ...]
    contacts: tuple[ApprovedContactSnapshot, ...]
    snapshot_sha256: str


def _sha256_canonical(payload: Any) -> str:
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def build_approved_snapshot_bundle(
    session: Session,
    *,
    canonical_org_uuids: list[UUID] | None = None,
    limit: int = 500,
) -> MasterSnapshotBundle:
    """Freeze a deterministic snapshot strictly containing Stage 5 approved entities."""
    val_stmt = (
        select(ValidationResult)
        .where(
            ValidationResult.approved_for_publication.is_(True),
            ValidationResult.decision == "approved",
        )
        .order_by(ValidationResult.canonical_org_uuid.asc())
        .limit(limit)
    )
    if canonical_org_uuids is not None:
        if not canonical_org_uuids:
            return MasterSnapshotBundle(organizations=(), contacts=(), snapshot_sha256=_sha256_canonical([]))
        val_stmt = select(ValidationResult).where(
            ValidationResult.canonical_org_uuid.in_(canonical_org_uuids),
            ValidationResult.approved_for_publication.is_(True),
            ValidationResult.decision == "approved",
        )

    approved_validations = list(session.scalars(val_stmt).all())
    if not approved_validations:
        return MasterSnapshotBundle(organizations=(), contacts=(), snapshot_sha256=_sha256_canonical([]))

    val_by_org: dict[UUID, ValidationResult] = {}
    for val in approved_validations:
        prev = val_by_org.get(val.canonical_org_uuid)
        if prev is None or val.validated_at >= prev.validated_at:
            val_by_org[val.canonical_org_uuid] = val

    target_uuids = list(val_by_org.keys())
    orgs = list(
        session.scalars(
            select(CanonicalOrganization)
            .where(
                CanonicalOrganization.id.in_(target_uuids),
                CanonicalOrganization.status == "active",
            )
            .order_by(CanonicalOrganization.canonical_org_id.asc())
        ).all()
    )
    if not orgs:
        return MasterSnapshotBundle(organizations=(), contacts=(), snapshot_sha256=_sha256_canonical([]))

    org_id_list = [o.id for o in orgs]
    links = list(
        session.scalars(
            select(OrganizationSourceLink).where(
                OrganizationSourceLink.canonical_org_uuid.in_(org_id_list),
                OrganizationSourceLink.is_active.is_(True),
            )
        ).all()
    )
    sources_by_org: dict[UUID, set[str]] = {}
    for lnk in links:
        sources_by_org.setdefault(lnk.canonical_org_uuid, set()).add(lnk.source_key)

    contacts = list(
        session.scalars(
            select(BusinessContact)
            .where(
                BusinessContact.canonical_org_uuid.in_(org_id_list),
                BusinessContact.is_suppressed.is_(False),
                BusinessContact.validation_status.notin_(["invalid", "suppressed", "rejected_privacy"]),
            )
            .order_by(BusinessContact.contact_key.asc())
        ).all()
    )
    contacts_by_org: dict[UUID, list[BusinessContact]] = {}
    for c in contacts:
        contacts_by_org.setdefault(c.canonical_org_uuid, []).append(c)

    org_snapshots: list[ApprovedOrgSnapshot] = []
    all_contacts: list[ApprovedContactSnapshot] = []

    for org in orgs:
        val_row = val_by_org[org.id]
        src_keys = tuple(sorted(sources_by_org.get(org.id, set())))
        org_contacts = [
            ApprovedContactSnapshot(
                contact_id=str(c.id),
                canonical_org_id=org.canonical_org_id,
                contact_type=c.contact_type,
                normalized_value=c.normalized_value,
                normalized_role=c.normalized_role,
                department=c.department,
                seniority_level=c.seniority_level,
                is_role_based=c.is_role_based_contact,
                validation_status=c.validation_status,
                confidence_score=c.confidence_score,
            )
            for c in contacts_by_org.get(org.id, [])
        ]
        all_contacts.extend(org_contacts)

        digest_material = {
            "canonical_org_id": org.canonical_org_id,
            "canonical_name": org.canonical_name,
            "primary_domain": org.primary_domain,
            "normalized_phone": org.normalized_phone,
            "country_code": org.country_code,
            "state_code": org.state_code,
            "city": org.city,
            "postal_code": org.postal_code,
            "primary_industry": org.primary_industry,
            "taxonomy_code": org.taxonomy_code,
            "quality_score": val_row.quality_score,
            "validation_version": val_row.validation_version,
            "source_keys": list(src_keys),
            "contacts": [
                {
                    "contact_type": oc.contact_type,
                    "normalized_value": oc.normalized_value,
                    "validation_status": oc.validation_status,
                }
                for oc in org_contacts
            ],
        }
        rec_sha = _sha256_canonical(digest_material)
        org_snapshots.append(
            ApprovedOrgSnapshot(
                canonical_org_uuid=org.id,
                canonical_org_id=org.canonical_org_id,
                canonical_name=org.canonical_name,
                primary_domain=org.primary_domain,
                normalized_phone=org.normalized_phone,
                country_code=org.country_code,
                state_code=org.state_code,
                city=org.city,
                postal_code=org.postal_code,
                primary_industry=org.primary_industry,
                taxonomy_code=org.taxonomy_code,
                quality_score=val_row.quality_score,
                validation_version=val_row.validation_version,
                source_keys=src_keys,
                contacts=tuple(org_contacts),
                record_sha256=rec_sha,
            )
        )

    snapshot_sha = _sha256_canonical(
        [{"id": o.canonical_org_id, "sha": o.record_sha256} for o in org_snapshots]
    )
    return MasterSnapshotBundle(
        organizations=tuple(org_snapshots),
        contacts=tuple(all_contacts),
        snapshot_sha256=snapshot_sha,
    )


def serialize_orgs_parquet(bundle: MasterSnapshotBundle, *, publication_version: str) -> bytes:
    """Serialize frozen approved organizations to an immutable Parquet byte buffer."""
    rows = [
        {
            "canonical_org_uuid": str(o.canonical_org_uuid),
            "canonical_org_id": o.canonical_org_id,
            "publication_version": publication_version,
            "canonical_name": o.canonical_name,
            "primary_domain": o.primary_domain,
            "normalized_phone": o.normalized_phone,
            "country_code": o.country_code,
            "state_code": o.state_code,
            "city": o.city,
            "postal_code": o.postal_code,
            "primary_industry": o.primary_industry,
            "taxonomy_code": o.taxonomy_code,
            "quality_score": float(o.quality_score),
            "validation_version": o.validation_version,
            "approved_contacts_count": len(o.contacts),
            "source_keys_json": json.dumps(list(o.source_keys)),
            "record_sha256": o.record_sha256,
        }
        for o in bundle.organizations
    ]
    schema = pa.schema(
        [
            ("canonical_org_uuid", pa.string()),
            ("canonical_org_id", pa.string()),
            ("publication_version", pa.string()),
            ("canonical_name", pa.string()),
            ("primary_domain", pa.string()),
            ("normalized_phone", pa.string()),
            ("country_code", pa.string()),
            ("state_code", pa.string()),
            ("city", pa.string()),
            ("postal_code", pa.string()),
            ("primary_industry", pa.string()),
            ("taxonomy_code", pa.string()),
            ("quality_score", pa.float64()),
            ("validation_version", pa.string()),
            ("approved_contacts_count", pa.int64()),
            ("source_keys_json", pa.string()),
            ("record_sha256", pa.string()),
        ]
    )
    table = pa.Table.from_pylist(rows, schema=schema)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    return buf.getvalue()


def serialize_contacts_parquet(bundle: MasterSnapshotBundle, *, publication_version: str) -> bytes:
    """Serialize frozen approved business contacts to an immutable Parquet byte buffer."""
    rows = [
        {
            "contact_id": c.contact_id,
            "canonical_org_id": c.canonical_org_id,
            "publication_version": publication_version,
            "contact_type": c.contact_type,
            "normalized_value": c.normalized_value,
            "normalized_role": c.normalized_role,
            "department": c.department,
            "seniority_level": c.seniority_level,
            "is_role_based": bool(c.is_role_based),
            "validation_status": c.validation_status,
            "confidence_score": float(c.confidence_score),
        }
        for c in bundle.contacts
    ]
    schema = pa.schema(
        [
            ("contact_id", pa.string()),
            ("canonical_org_id", pa.string()),
            ("publication_version", pa.string()),
            ("contact_type", pa.string()),
            ("normalized_value", pa.string()),
            ("normalized_role", pa.string()),
            ("department", pa.string()),
            ("seniority_level", pa.string()),
            ("is_role_based", pa.bool_()),
            ("validation_status", pa.string()),
            ("confidence_score", pa.float64()),
        ]
    )
    table = pa.Table.from_pylist(rows, schema=schema)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    return buf.getvalue()
