"""Stage 7 PostgreSQL search projection synchronization & Redis cache invalidation."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from packages.core.config import PlatformSettings, get_settings
from packages.core.logging import get_logger
from packages.database.models import (
    BusinessContact,
    CompanySearchProjection,
    ContactSearchProjection,
    MasterCompanyRecord,
    PublicationOutboxEvent,
)
from packages.database.repositories import AuditProvenanceRepository, ServingProjectionRepository
from packages.integrations.redis import build_redis_client

_logger = get_logger("packages.agents.stage_7_serving.projection")

_CACHE_VERSION_KEY = "dex:search:cache_version"


@runtime_checkable
class SearchCacheProtocol(Protocol):
    """Cache interface for Redis/Valkey in live runtime and in-memory mocks in unit tests."""

    def get_str(self, key: str) -> str | None: ...

    def set_str(self, key: str, value: str, *, ttl_seconds: int = 60) -> None: ...

    def incr_version(self) -> int: ...

    def current_version(self) -> int: ...


class RedisSearchCache:
    """Redis/Valkey-backed cache adapter with safe degraded fallback on transient connection loss."""

    def __init__(self, settings: PlatformSettings | None = None) -> None:
        self._client = build_redis_client(settings or get_settings())

    def get_str(self, key: str) -> str | None:
        try:
            val = self._client.get(key)
            return str(val) if val is not None else None
        except Exception:
            return None

    def set_str(self, key: str, value: str, *, ttl_seconds: int = 60) -> None:
        try:
            self._client.setex(key, ttl_seconds, value)
        except Exception:
            pass

    def incr_version(self) -> int:
        try:
            res = self._client.incr(_CACHE_VERSION_KEY)
            return int(str(res))
        except Exception:
            return 1

    def current_version(self) -> int:
        try:
            val = self._client.get(_CACHE_VERSION_KEY)
            return int(str(val)) if val is not None else 1
        except Exception:
            return 1


class InMemorySearchCache:
    """Deterministic in-memory cache implementation for unit tests."""

    def __init__(self) -> None:
        self._data: dict[str, str] = {}
        self._version = 1

    def get_str(self, key: str) -> str | None:
        return self._data.get(key)

    def set_str(self, key: str, value: str, *, ttl_seconds: int = 60) -> None:
        self._data[key] = value

    def incr_version(self) -> int:
        self._version += 1
        return self._version

    def current_version(self) -> int:
        return self._version


@dataclass(frozen=True)
class Stage7ProjectionSummary:
    """Summary metrics emitted by Stage 7 projection synchronization."""

    run_id: str
    companies_projected: int
    contacts_projected: int
    suppressed_contacts_purged: int
    outbox_events_dispatched: int
    cache_version: int


def _build_search_document(master: MasterCompanyRecord) -> str:
    source_keys = " ".join(str(s) for s in master.profile_json.get("source_keys", []))
    roles = " ".join(
        str(c.get("normalized_role", ""))
        for c in master.profile_json.get("contacts", [])
        if isinstance(c, dict)
    )
    parts = [
        master.canonical_name,
        master.primary_domain or "",
        master.city or "",
        master.state_code or "",
        master.country_code or "",
        master.primary_industry or "",
        master.taxonomy_code or "",
        source_keys,
        roles,
    ]
    return " ".join(p.strip() for p in parts if p and p.strip())


class Stage7ProjectionService:
    """Projects Stage 6 published MasterCompanyRecords into PostgreSQL FTS & pg_trgm tables."""

    def __init__(self, *, cache: SearchCacheProtocol | None = None) -> None:
        self._cache = cache

    def project_from_master(
        self,
        session: Session,
        *,
        run_id: str,
        canonical_org_uuids: list[UUID] | None = None,
        tenant_id: str | None = None,
        limit: int = 500,
    ) -> Stage7ProjectionSummary:
        """Synchronize PostgreSQL serving projections strictly from Stage 6 master records."""
        stmt = (
            select(MasterCompanyRecord)
            .where(MasterCompanyRecord.publication_status == "active")
            .order_by(MasterCompanyRecord.canonical_org_id.asc())
            .limit(limit)
        )
        if canonical_org_uuids is not None:
            if not canonical_org_uuids:
                return Stage7ProjectionSummary(
                    run_id=run_id,
                    companies_projected=0,
                    contacts_projected=0,
                    suppressed_contacts_purged=0,
                    outbox_events_dispatched=0,
                    cache_version=self._cache.current_version() if self._cache else 1,
                )
            stmt = select(MasterCompanyRecord).where(
                MasterCompanyRecord.canonical_org_uuid.in_(canonical_org_uuids),
                MasterCompanyRecord.publication_status == "active",
            )

        masters = list(session.scalars(stmt).all())
        repo = ServingProjectionRepository(session)
        audit = AuditProvenanceRepository(session)

        companies_projected = 0
        contacts_projected = 0
        purged = 0

        for master in masters:
            search_doc = _build_search_document(master)
            repo.upsert_company_projection(
                canonical_org_uuid=master.canonical_org_uuid,
                canonical_org_id=master.canonical_org_id,
                tenant_id=tenant_id,
                canonical_name=master.canonical_name,
                normalized_name=master.canonical_name.lower(),
                primary_domain=master.primary_domain,
                normalized_phone=master.normalized_phone,
                country_code=master.country_code,
                state_code=master.state_code,
                city=master.city,
                postal_code=master.postal_code,
                primary_industry=master.primary_industry,
                taxonomy_code=master.taxonomy_code,
                quality_score=master.quality_score,
                approved_contacts_count=master.approved_contacts_count,
                publication_version=master.latest_publication_version,
                search_document=search_doc,
                profile_json=dict(master.profile_json),
            )
            companies_projected += 1

            # Project non-suppressed contacts and purge suppressed ones from serving projections
            all_contacts = list(
                session.scalars(
                    select(BusinessContact).where(
                        BusinessContact.canonical_org_uuid == master.canonical_org_uuid
                    )
                ).all()
            )
            for contact in all_contacts:
                if contact.is_suppressed or contact.validation_status in {
                    "invalid",
                    "suppressed",
                    "rejected_privacy",
                }:
                    existing_proj = session.scalar(
                        select(ContactSearchProjection).where(
                            ContactSearchProjection.business_contact_id == contact.id
                        )
                    )
                    if existing_proj is not None:
                        session.delete(existing_proj)
                        purged += 1
                    continue

                repo.upsert_contact_projection(
                    business_contact_id=contact.id,
                    canonical_org_uuid=master.canonical_org_uuid,
                    canonical_org_id=master.canonical_org_id,
                    tenant_id=tenant_id,
                    company_name=master.canonical_name,
                    contact_type=contact.contact_type,
                    full_name=contact.full_name,
                    normalized_role=contact.normalized_role,
                    department=contact.department,
                    seniority_level=contact.seniority_level,
                    is_role_based=contact.is_role_based_contact,
                    contact_value=contact.normalized_value,
                    country_code=master.country_code,
                    validation_status=contact.validation_status,
                    confidence_score=contact.confidence_score,
                    is_suppressed=False,
                )
                contacts_projected += 1

        # Purge any CompanySearchProjection whose MasterCompanyRecord is no longer active
        if canonical_org_uuids is None:
            active_uuids = {m.canonical_org_uuid for m in masters}
            all_projected = list(session.scalars(select(CompanySearchProjection)).all())
            for proj in all_projected:
                if proj.canonical_org_uuid not in active_uuids and proj.is_active:
                    proj.is_active = False

        # Mark downstream Stage 7 outbox notifications dispatched
        outbox_rows = list(
            session.scalars(
                select(PublicationOutboxEvent).where(
                    PublicationOutboxEvent.target_sink == "downstream_stage7",
                    PublicationOutboxEvent.status == "pending",
                )
            ).all()
        )
        for ev in outbox_rows:
            ev.status = "dispatched"
            ev.attempt_count += 1

        cache_ver = self._cache.incr_version() if self._cache is not None else 1
        audit.record_event(
            actor="stage_7_serving",
            action="search_projection_synced",
            resource_type="search_projection",
            correlation_id=run_id,
            metadata_json={
                "companies_projected": companies_projected,
                "contacts_projected": contacts_projected,
                "suppressed_purged": purged,
                "cache_version": cache_ver,
            },
        )
        _logger.info(
            "Stage 7 PostgreSQL search projections synchronized",
            extra={
                "correlation_id": run_id,
                "metadata": {
                    "companies_projected": companies_projected,
                    "contacts_projected": contacts_projected,
                    "cache_version": cache_ver,
                },
            },
        )
        return Stage7ProjectionSummary(
            run_id=run_id,
            companies_projected=companies_projected,
            contacts_projected=contacts_projected,
            suppressed_contacts_purged=purged,
            outbox_events_dispatched=len(outbox_rows),
            cache_version=cache_ver,
        )


def serialize_projection_item(proj: CompanySearchProjection) -> dict[str, Any]:
    """Serialize CompanySearchProjection ORM row into a JSON-ready summary dictionary."""
    return {
        "canonical_org_uuid": str(proj.canonical_org_uuid),
        "canonical_org_id": proj.canonical_org_id,
        "canonical_name": proj.canonical_name,
        "primary_domain": proj.primary_domain,
        "normalized_phone": proj.normalized_phone,
        "country_code": proj.country_code,
        "state_code": proj.state_code,
        "city": proj.city,
        "postal_code": proj.postal_code,
        "primary_industry": proj.primary_industry,
        "taxonomy_code": proj.taxonomy_code,
        "quality_score": proj.quality_score,
        "approved_contacts_count": proj.approved_contacts_count,
        "publication_version": proj.publication_version,
        "tenant_id": proj.tenant_id,
    }
