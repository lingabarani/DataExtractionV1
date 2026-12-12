"""PostgreSQL FTS + pg_trgm fuzzy search service with Redis caching and tenant isolation."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any

from rapidfuzz import fuzz
from sqlalchemy import desc, func, or_, select, text
from sqlalchemy.orm import Session

from packages.agents.stage_7_serving.projection import (
    SearchCacheProtocol,
    serialize_projection_item,
)
from packages.database.models import (
    CompanySearchProjection,
    ContactSearchProjection,
    FieldProvenance,
    OrganizationSourceLink,
    ValidationResult,
)
from packages.database.repositories import ServingProjectionRepository


@dataclass(frozen=True)
class CompanySearchParams:
    """Query & filter specification for Stage 7 company search."""

    query: str | None = None
    fuzzy: bool = True
    country_code: str | None = None
    state_code: str | None = None
    city: str | None = None
    taxonomy_code: str | None = None
    min_quality_score: float = 0.0
    limit: int = 20
    offset: int = 0


@dataclass(frozen=True)
class ContactSearchParams:
    """Query & filter specification for verified non-suppressed contacts."""

    query: str | None = None
    canonical_org_id: str | None = None
    department: str | None = None
    contact_type: str | None = None
    country_code: str | None = None
    limit: int = 25
    offset: int = 0


class PostgresSearchService:
    """Customer-facing PostgreSQL FTS + pg_trgm serving layer (zero OpenSearch)."""

    def __init__(self, *, cache: SearchCacheProtocol | None = None) -> None:
        self._cache = cache

    def search_companies(
        self,
        session: Session,
        params: CompanySearchParams,
        *,
        tenant_id: str,
    ) -> dict[str, Any]:
        """Search tenant-visible company projections using PostgreSQL FTS + pg_trgm + Redis."""
        cache_key: str | None = None
        if self._cache is not None:
            ver = self._cache.current_version()
            digest = hashlib.sha256(
                json.dumps(
                    {
                        "tenant_id": tenant_id,
                        "query": params.query,
                        "fuzzy": params.fuzzy,
                        "country": params.country_code,
                        "state": params.state_code,
                        "city": params.city,
                        "tax": params.taxonomy_code,
                        "min_q": params.min_quality_score,
                        "limit": params.limit,
                        "offset": params.offset,
                    },
                    sort_keys=True,
                ).encode("utf-8")
            ).hexdigest()[:24]
            cache_key = f"dex:v{ver}:{tenant_id}:co_search:{digest}"
            cached_raw = self._cache.get_str(cache_key)
            if cached_raw is not None:
                payload = json.loads(cached_raw)
                payload["cache_hit"] = True
                return dict(payload)

        dialect = session.bind.dialect.name if session.bind is not None else "sqlite"
        base_filters: list[Any] = [
            CompanySearchProjection.is_active.is_(True),
            or_(
                CompanySearchProjection.tenant_id.is_(None),
                CompanySearchProjection.tenant_id == tenant_id,
            ),
            CompanySearchProjection.quality_score >= params.min_quality_score,
        ]
        if params.country_code:
            base_filters.append(
                CompanySearchProjection.country_code == params.country_code.strip().upper()
            )
        if params.state_code:
            base_filters.append(
                CompanySearchProjection.state_code == params.state_code.strip().upper()
            )
        if params.city:
            base_filters.append(CompanySearchProjection.city.ilike(f"%{params.city.strip()}%"))
        if params.taxonomy_code:
            base_filters.append(
                CompanySearchProjection.taxonomy_code == params.taxonomy_code.strip()
            )

        q = (params.query or "").strip()
        items_out: list[dict[str, Any]] = []
        total = 0

        if q and dialect == "postgresql":
            if params.fuzzy:
                session.execute(text("SELECT set_limit(0.18)"))
            ts_query = func.plainto_tsquery("simple", q)
            fts_match = CompanySearchProjection.search_tsv.op("@@")(ts_query)
            if params.fuzzy:
                trgm_name = CompanySearchProjection.canonical_name.op("%")(q)
                trgm_doc = CompanySearchProjection.search_document.op("%")(q)
                search_pred = or_(fts_match, trgm_name, trgm_doc)
                rank_expr = (
                    func.coalesce(func.ts_rank_cd(CompanySearchProjection.search_tsv, ts_query), 0.0)
                    + func.similarity(CompanySearchProjection.canonical_name, q)
                )
            else:
                search_pred = fts_match
                rank_expr = func.coalesce(
                    func.ts_rank_cd(CompanySearchProjection.search_tsv, ts_query), 0.0
                )

            all_filters = [*base_filters, search_pred]
            total = int(
                session.scalar(
                    select(func.count()).select_from(CompanySearchProjection).where(*all_filters)
                )
                or 0
            )
            stmt = (
                select(CompanySearchProjection, rank_expr.label("score"))
                .where(*all_filters)
                .order_by(desc("score"), CompanySearchProjection.quality_score.desc())
                .offset(params.offset)
                .limit(params.limit)
            )
            for row, score in session.execute(stmt).all():
                item = serialize_projection_item(row)
                item["relevance_score"] = round(float(score or 0.0), 4)
                items_out.append(item)

        elif q:
            # SQLite unit-test fallback combining substring + RapidFuzz partial ratio
            candidates = list(
                session.scalars(
                    select(CompanySearchProjection)
                    .where(*base_filters)
                    .order_by(CompanySearchProjection.quality_score.desc())
                ).all()
            )
            q_lower = q.lower()
            scored_rows: list[tuple[float, CompanySearchProjection]] = []
            for row in candidates:
                haystack = f"{row.canonical_name} {row.search_document}".lower()
                tokens = [t for t in q_lower.split() if t]
                fts_like = all(tok in haystack for tok in tokens)
                fuzzy_ratio = max(
                    fuzz.WRatio(q_lower, row.canonical_name.lower()),
                    fuzz.partial_ratio(q_lower, row.search_document.lower()),
                ) / 100.0
                if fts_like or (params.fuzzy and fuzzy_ratio >= 0.58):
                    combined = (1.0 if fts_like else 0.0) + fuzzy_ratio
                    scored_rows.append((combined, row))
            scored_rows.sort(
                key=lambda pair: (pair[0], pair[1].quality_score),
                reverse=True,
            )
            total = len(scored_rows)
            page_rows = scored_rows[params.offset : params.offset + params.limit]
            for score, row in page_rows:
                item = serialize_projection_item(row)
                item["relevance_score"] = round(score, 4)
                items_out.append(item)

        else:
            total = int(
                session.scalar(
                    select(func.count()).select_from(CompanySearchProjection).where(*base_filters)
                )
                or 0
            )
            rows = list(
                session.scalars(
                    select(CompanySearchProjection)
                    .where(*base_filters)
                    .order_by(
                        CompanySearchProjection.quality_score.desc(),
                        CompanySearchProjection.canonical_name.asc(),
                    )
                    .offset(params.offset)
                    .limit(params.limit)
                ).all()
            )
            for row in rows:
                item = serialize_projection_item(row)
                item["relevance_score"] = row.quality_score
                items_out.append(item)

        result = {
            "total": total,
            "limit": params.limit,
            "offset": params.offset,
            "search_backend": "postgresql_fts_pg_trgm" if dialect == "postgresql" else "sqlite_test_fallback",
            "cache_hit": False,
            "items": items_out,
        }
        if self._cache is not None and cache_key is not None:
            self._cache.set_str(cache_key, json.dumps(result), ttl_seconds=60)
        return result

    def get_company_profile(
        self,
        session: Session,
        *,
        canonical_org_id: str,
        tenant_id: str,
    ) -> dict[str, Any] | None:
        """Fetch detailed company profile including non-suppressed contacts & provenance."""
        proj = ServingProjectionRepository(session).get_visible_company_by_id(
            canonical_org_id, tenant_id=tenant_id
        )
        if proj is None:
            return None

        contacts = list(
            session.scalars(
                select(ContactSearchProjection)
                .where(
                    ContactSearchProjection.canonical_org_uuid == proj.canonical_org_uuid,
                    ContactSearchProjection.is_suppressed.is_(False),
                )
                .order_by(ContactSearchProjection.confidence_score.desc())
            ).all()
        )
        validation = session.scalar(
            select(ValidationResult)
            .where(ValidationResult.canonical_org_uuid == proj.canonical_org_uuid)
            .order_by(ValidationResult.validated_at.desc())
            .limit(1)
        )
        links = list(
            session.scalars(
                select(OrganizationSourceLink).where(
                    OrganizationSourceLink.canonical_org_uuid == proj.canonical_org_uuid,
                    OrganizationSourceLink.is_active.is_(True),
                )
            ).all()
        )
        prov_rows = list(
            session.scalars(
                select(FieldProvenance)
                .where(FieldProvenance.entity_id == str(proj.canonical_org_uuid))
                .limit(20)
            ).all()
        )

        profile = serialize_projection_item(proj)
        profile["contacts"] = [
            {
                "contact_id": str(c.business_contact_id),
                "contact_type": c.contact_type,
                "full_name": c.full_name,
                "normalized_role": c.normalized_role,
                "department": c.department,
                "seniority_level": c.seniority_level,
                "is_role_based": c.is_role_based,
                "contact_value": c.contact_value,
                "validation_status": c.validation_status,
                "confidence_score": c.confidence_score,
            }
            for c in contacts
        ]
        profile["validation"] = (
            {
                "decision": validation.decision,
                "validation_version": validation.validation_version,
                "quality_score": validation.quality_score,
                "field_score": validation.field_score,
                "provenance_score": validation.provenance_score,
                "freshness_score": validation.freshness_score,
                "contact_score": validation.contact_score,
            }
            if validation is not None
            else None
        )
        profile["sources"] = sorted({lnk.source_key for lnk in links})
        profile["field_provenance_count"] = len(prov_rows)
        return profile

    def search_contacts(
        self,
        session: Session,
        params: ContactSearchParams,
        *,
        tenant_id: str,
    ) -> dict[str, Any]:
        """Search verified, non-suppressed contacts scoped by tenant visibility."""
        filters: list[Any] = [
            ContactSearchProjection.is_suppressed.is_(False),
            or_(
                ContactSearchProjection.tenant_id.is_(None),
                ContactSearchProjection.tenant_id == tenant_id,
            ),
        ]
        if params.canonical_org_id:
            filters.append(
                ContactSearchProjection.canonical_org_id == params.canonical_org_id.strip()
            )
        if params.department:
            filters.append(
                ContactSearchProjection.department == params.department.strip().lower()
            )
        if params.contact_type:
            filters.append(
                ContactSearchProjection.contact_type == params.contact_type.strip().lower()
            )
        if params.country_code:
            filters.append(
                ContactSearchProjection.country_code == params.country_code.strip().upper()
            )

        q = (params.query or "").strip()
        if q:
            dialect = session.bind.dialect.name if session.bind is not None else "sqlite"
            if dialect == "postgresql":
                filters.append(
                    or_(
                        ContactSearchProjection.normalized_role.op("%")(q),
                        ContactSearchProjection.company_name.op("%")(q),
                        ContactSearchProjection.contact_value.ilike(f"%{q}%"),
                    )
                )
            else:
                filters.append(
                    or_(
                        ContactSearchProjection.normalized_role.ilike(f"%{q}%"),
                        ContactSearchProjection.company_name.ilike(f"%{q}%"),
                        ContactSearchProjection.contact_value.ilike(f"%{q}%"),
                        ContactSearchProjection.full_name.ilike(f"%{q}%"),
                    )
                )

        total = int(
            session.scalar(
                select(func.count()).select_from(ContactSearchProjection).where(*filters)
            )
            or 0
        )
        rows = list(
            session.scalars(
                select(ContactSearchProjection)
                .where(*filters)
                .order_by(ContactSearchProjection.confidence_score.desc())
                .offset(params.offset)
                .limit(params.limit)
            ).all()
        )
        return {
            "total": total,
            "limit": params.limit,
            "offset": params.offset,
            "items": [
                {
                    "contact_id": str(r.business_contact_id),
                    "canonical_org_id": r.canonical_org_id,
                    "company_name": r.company_name,
                    "contact_type": r.contact_type,
                    "full_name": r.full_name,
                    "normalized_role": r.normalized_role,
                    "department": r.department,
                    "seniority_level": r.seniority_level,
                    "contact_value": r.contact_value,
                    "country_code": r.country_code,
                    "validation_status": r.validation_status,
                    "confidence_score": r.confidence_score,
                }
                for r in rows
            ],
        }
