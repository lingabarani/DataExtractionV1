"""Repository for Stage 2 crawl evidence and versioned company enrichment records."""

from __future__ import annotations

import hashlib
from typing import Any
from uuid import UUID

from sqlalchemy import exists, select

from packages.database.models.enrichment import (
    EnrichedCompanyObservation,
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
        stmt = select(EnrichedCompanyObservation).where(
            EnrichedCompanyObservation.observation_id == observation_id,
            EnrichedCompanyObservation.extraction_version == extraction_version,
        )
        existing = self.session.scalar(stmt)
        if existing is not None:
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
