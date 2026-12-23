"""Repository for Stage 2 crawl evidence and versioned company enrichment records."""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from sqlalchemy import exists, select

from packages.database.models.enrichment import (
    EnrichedCompanyObservation,
    Stage2OrganizationCheckpoint,
    Stage2QueryResultLink,
    Stage2SearchQuery,
    Stage2SearchResult,
    WebsiteCrawlEvidence,
)
from packages.database.models.raw_observation import RawObservation
from packages.database.repositories.base import BaseRepository


class EnrichmentRepository(BaseRepository[EnrichedCompanyObservation]):
    """Manages idempotent crawl evidence and versioned Stage 2 company enrichments."""

    model = EnrichedCompanyObservation

    @staticmethod
    def compute_content_sha256(content: str) -> str:
        return hashlib.sha256(content.encode("utf-8")).hexdigest()

    def record_crawl_evidence(
        self,
        *,
        observation_id: UUID,
        source_key: str,
        target_url: str,
        final_url: str,
        domain: str,
        http_status: int,
        content_type: str | None,
        content_sha256: str,
        robots_allowed: bool,
        raw_storage_uri: str | None,
        extracted_text_preview: str,
        extraction_version: str = "2.0.0",
        evidence_json: dict[str, Any] | None = None,
    ) -> WebsiteCrawlEvidence:
        stmt = select(WebsiteCrawlEvidence).where(
            WebsiteCrawlEvidence.observation_id == observation_id,
            WebsiteCrawlEvidence.content_sha256 == content_sha256,
            WebsiteCrawlEvidence.extraction_version == extraction_version,
        )
        existing = self.session.scalar(stmt)
        if existing is not None:
            return existing

        evidence = WebsiteCrawlEvidence(
            observation_id=observation_id,
            source_key=source_key,
            target_url=target_url,
            final_url=final_url,
            domain=domain,
            http_status=http_status,
            content_type=content_type,
            content_sha256=content_sha256,
            robots_allowed=robots_allowed,
            raw_storage_uri=raw_storage_uri,
            extracted_text_preview=extracted_text_preview,
            extraction_version=extraction_version,
            evidence_json=dict(evidence_json or {}),
        )
        self.session.add(evidence)
        self.session.flush()
        return evidence

    def upsert_enriched_observation(
        self,
        *,
        observation_id: UUID,
        organization_id: UUID | None = None,
        crawl_evidence_id: UUID | None,
        source_key: str,
        source_channel: str,
        run_id: str,
        extraction_version: str = "2.0.0",
        llm_model: str | None = None,
        prompt_version: str | None = None,
        canonical_domain: str | None = None,
        website_url: str | None = None,
        website_verified: bool = False,
        company_name: str | None = None,
        description: str | None = None,
        primary_industry: str | None = None,
        taxonomy_code: str | None = None,
        taxonomy_system: str | None = None,
        sub_industries_json: list[str] | None = None,
        tech_stack_json: list[str] | None = None,
        leadership_cues_json: list[dict[str, Any]] | None = None,
        business_contacts_json: list[dict[str, Any]] | None = None,
        overall_confidence: float = 0.0,
        field_confidences_json: dict[str, float] | None = None,
        enriched_payload_json: dict[str, Any] | None = None,
    ) -> EnrichedCompanyObservation:
        if organization_id is not None:
            stmt = select(EnrichedCompanyObservation).where(
                EnrichedCompanyObservation.organization_id == organization_id,
                EnrichedCompanyObservation.extraction_version == extraction_version,
            )
        else:
            stmt = select(EnrichedCompanyObservation).where(
                EnrichedCompanyObservation.observation_id == observation_id,
                EnrichedCompanyObservation.organization_id.is_(None),
                EnrichedCompanyObservation.extraction_version == extraction_version,
            )
        existing = self.session.scalar(stmt)
        if existing is not None:
            existing.observation_id = observation_id
            existing.crawl_evidence_id = crawl_evidence_id
            existing.run_id = run_id
            existing.llm_model = llm_model
            existing.prompt_version = prompt_version
            existing.canonical_domain = canonical_domain
            existing.website_url = website_url
            existing.website_verified = website_verified
            existing.company_name = company_name
            existing.description = description
            existing.primary_industry = primary_industry
            existing.taxonomy_code = taxonomy_code
            existing.taxonomy_system = taxonomy_system
            existing.sub_industries_json = list(sub_industries_json or [])
            existing.tech_stack_json = list(tech_stack_json or [])
            existing.leadership_cues_json = list(leadership_cues_json or [])
            existing.business_contacts_json = list(business_contacts_json or [])
            existing.overall_confidence = overall_confidence
            existing.field_confidences_json = dict(field_confidences_json or {})
            existing.enriched_payload_json = dict(enriched_payload_json or {})
            self.session.flush()
            return existing

        entity = EnrichedCompanyObservation(
            observation_id=observation_id,
            organization_id=organization_id,
            crawl_evidence_id=crawl_evidence_id,
            source_key=source_key,
            source_channel=source_channel,
            run_id=run_id,
            extraction_version=extraction_version,
            llm_model=llm_model,
            prompt_version=prompt_version,
            canonical_domain=canonical_domain,
            website_url=website_url,
            website_verified=website_verified,
            company_name=company_name,
            description=description,
            primary_industry=primary_industry,
            taxonomy_code=taxonomy_code,
            taxonomy_system=taxonomy_system,
            sub_industries_json=list(sub_industries_json or []),
            tech_stack_json=list(tech_stack_json or []),
            leadership_cues_json=list(leadership_cues_json or []),
            business_contacts_json=list(business_contacts_json or []),
            overall_confidence=overall_confidence,
            field_confidences_json=dict(field_confidences_json or {}),
            enriched_payload_json=dict(enriched_payload_json or {}),
        )
        return self.add(entity)

    def get_by_observation_and_version(
        self,
        *,
        observation_id: UUID,
        extraction_version: str,
    ) -> EnrichedCompanyObservation | None:
        stmt = select(EnrichedCompanyObservation).where(
            EnrichedCompanyObservation.observation_id == observation_id,
            EnrichedCompanyObservation.extraction_version == extraction_version,
        )
        return self.session.scalar(stmt)

    def list_by_observation(self, observation_id: UUID) -> list[EnrichedCompanyObservation]:
        stmt = (
            select(EnrichedCompanyObservation)
            .where(EnrichedCompanyObservation.observation_id == observation_id)
            .order_by(EnrichedCompanyObservation.created_at.desc())
        )
        return list(self.session.scalars(stmt).all())

    def list_pending_raw_observations(
        self,
        *,
        extraction_version: str = "2.0.0",
        source_key: str | None = None,
        limit: int = 50,
    ) -> list[RawObservation]:
        already_enriched = exists().where(
            EnrichedCompanyObservation.observation_id == RawObservation.id,
            EnrichedCompanyObservation.extraction_version == extraction_version,
        )
        stmt = select(RawObservation).where(~already_enriched)
        if source_key is not None:
            stmt = stmt.where(RawObservation.source_key == source_key)
        stmt = stmt.order_by(RawObservation.collected_at.asc()).limit(limit)
        return list(self.session.scalars(stmt).all())

    def upsert_search_queries(
        self,
        *,
        organization_id: UUID,
        raw_observation_id: UUID | None,
        run_id: str,
        queries: Sequence[dict[str, Any]],
    ) -> list[Stage2SearchQuery]:
        rows: list[Stage2SearchQuery] = []
        for q in queries:
            qid = str(q["query_id"])
            existing = self.session.scalar(
                select(Stage2SearchQuery).where(
                    Stage2SearchQuery.organization_id == organization_id,
                    Stage2SearchQuery.query_id == qid,
                )
            )
            if existing is not None:
                rows.append(existing)
                continue
            row = Stage2SearchQuery(
                organization_id=organization_id,
                raw_observation_id=raw_observation_id,
                run_id=run_id,
                query_id=qid,
                query_category=str(q["query_category"]),
                query_text=str(q["query_text"]),
                priority=int(q.get("priority", 5)),
                country=str(q.get("country", "US")),
                language=str(q.get("language", "en")),
                execution_status=str(q.get("execution_status", "pending")),
            )
            self.session.add(row)
            rows.append(row)
        self.session.flush()
        return rows

    def list_pending_search_queries(self, organization_id: UUID) -> list[Stage2SearchQuery]:
        return list(
            self.session.scalars(
                select(Stage2SearchQuery)
                .where(
                    Stage2SearchQuery.organization_id == organization_id,
                    Stage2SearchQuery.execution_status.in_(["pending", "failed"]),
                )
                .order_by(Stage2SearchQuery.priority.asc(), Stage2SearchQuery.id.asc())
            ).all()
        )

    def mark_search_query_status(
        self,
        query_row: Stage2SearchQuery,
        *,
        execution_status: str,
        result_count: int | None = None,
        last_error: str | None = None,
        increment_attempts: bool = True,
    ) -> Stage2SearchQuery:
        query_row.execution_status = execution_status
        if increment_attempts:
            query_row.attempts = int(query_row.attempts or 0) + 1
        if result_count is not None:
            query_row.result_count = result_count
        query_row.last_error = last_error
        query_row.executed_at = datetime.now(timezone.utc)
        self.session.flush()
        return query_row

    def upsert_search_result_and_link(
        self,
        *,
        organization_id: UUID,
        query_record_id: UUID,
        query_category: str,
        normalized_url: str,
        domain: str,
        result_class: str,
        title: str,
        snippet: str,
        engine: str | None,
        rank: int,
        http_verified: bool = False,
        metadata_json: dict[str, Any] | None = None,
    ) -> Stage2SearchResult:
        url_sha256 = hashlib.sha256(normalized_url.encode("utf-8")).hexdigest()
        res = self.session.scalar(
            select(Stage2SearchResult).where(
                Stage2SearchResult.organization_id == organization_id,
                Stage2SearchResult.url_sha256 == url_sha256,
            )
        )
        if res is None:
            res = Stage2SearchResult(
                organization_id=organization_id,
                normalized_url=normalized_url[:1000],
                url_sha256=url_sha256,
                domain=domain[:255],
                result_class=result_class,
                title=title[:500],
                snippet=snippet,
                engine=engine,
                http_verified=http_verified,
                metadata_json=dict(metadata_json or {}),
            )
            self.session.add(res)
            self.session.flush()
        elif http_verified and not res.http_verified:
            res.http_verified = True

        link = self.session.scalar(
            select(Stage2QueryResultLink).where(
                Stage2QueryResultLink.query_record_id == query_record_id,
                Stage2QueryResultLink.result_record_id == res.id,
            )
        )
        if link is None:
            link = Stage2QueryResultLink(
                query_record_id=query_record_id,
                result_record_id=res.id,
                query_category=query_category,
                rank=rank,
            )
            self.session.add(link)
            self.session.flush()
        return res

    def list_search_results_for_organization(
        self,
        organization_id: UUID,
    ) -> list[Stage2SearchResult]:
        return list(
            self.session.scalars(
                select(Stage2SearchResult)
                .where(Stage2SearchResult.organization_id == organization_id)
                .order_by(Stage2SearchResult.created_at.asc())
            ).all()
        )

    def get_organization_checkpoint(
        self,
        *,
        organization_id: UUID,
        extraction_version: str = "2.0.0",
    ) -> Stage2OrganizationCheckpoint | None:
        return self.session.scalar(
            select(Stage2OrganizationCheckpoint).where(
                Stage2OrganizationCheckpoint.organization_id == organization_id,
                Stage2OrganizationCheckpoint.extraction_version == extraction_version,
            )
        )

    def upsert_organization_checkpoint(
        self,
        *,
        organization_id: UUID,
        raw_observation_id: UUID | None,
        run_id: str,
        extraction_version: str = "2.0.0",
        status: str,
        queries_total: int | None = None,
        queries_completed: int | None = None,
        queries_failed: int | None = None,
        results_discovered: int | None = None,
        website_verified: bool | None = None,
        crawl_status: str | None = None,
        extraction_status: str | None = None,
        last_error: str | None = None,
    ) -> Stage2OrganizationCheckpoint:
        chk = self.get_organization_checkpoint(
            organization_id=organization_id,
            extraction_version=extraction_version,
        )
        now = datetime.now(timezone.utc)
        if chk is None:
            chk = Stage2OrganizationCheckpoint(
                organization_id=organization_id,
                raw_observation_id=raw_observation_id,
                extraction_version=extraction_version,
                run_id=run_id,
                status=status,
                queries_total=queries_total or 0,
                queries_completed=queries_completed or 0,
                queries_failed=queries_failed or 0,
                results_discovered=results_discovered or 0,
                website_verified=bool(website_verified),
                crawl_status=crawl_status or "pending",
                extraction_status=extraction_status or "pending",
                last_error=last_error,
                completed_at=now if status == "completed" else None,
            )
            self.session.add(chk)
        else:
            chk.run_id = run_id
            chk.status = status
            if queries_total is not None:
                chk.queries_total = queries_total
            if queries_completed is not None:
                chk.queries_completed = queries_completed
            if queries_failed is not None:
                chk.queries_failed = queries_failed
            if results_discovered is not None:
                chk.results_discovered = results_discovered
            if website_verified is not None:
                chk.website_verified = website_verified
            if crawl_status is not None:
                chk.crawl_status = crawl_status
            if extraction_status is not None:
                chk.extraction_status = extraction_status
            chk.last_error = last_error
            if status == "completed":
                chk.completed_at = now
        self.session.flush()
        return chk
