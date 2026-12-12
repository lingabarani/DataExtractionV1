"""End-to-end Stage 2 Company Enrichment pipeline preserving evidence and versions."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy.orm import Session

from packages.agents.stage_2_enrichment.ai_extractor import AICompanyExtractor
from packages.agents.stage_2_enrichment.crawler import SafeWebsiteCrawler
from packages.agents.stage_2_enrichment.schemas import CrawledPageArtifact, EnrichmentResult
from packages.agents.stage_2_enrichment.website_discovery import WebsiteDiscoveryService
from packages.core.config import REPO_ROOT, PlatformSettings, get_settings
from packages.core.exceptions import BlockedAccessError, ConnectorError, SSRFSecurityError
from packages.core.logging import get_logger, redact_text
from packages.database.models import RawObservation
from packages.database.repositories import (
    AuditProvenanceRepository,
    DeadLetterRepository,
    EnrichmentRepository,
)
from packages.integrations.minio import ObjectStorageClient

STAGE2_EXTRACTION_VERSION = "2.0.0"

_logger = get_logger("packages.agents.stage_2_enrichment.pipeline")


@dataclass(frozen=True)
class Stage2BatchSummary:
    """Batch summary for a Stage 2 Temporal or CLI enrichment run."""

    run_id: str
    extraction_version: str
    observations_targeted: int
    enriched_count: int
    blocked_or_unverified_count: int
    failed_count: int
    llm_used_count: int


class Stage2EnrichmentService:
    """Orchestrates discovery, crawling, HTML/LLM extraction, evidence storage, and provenance."""

    def __init__(
        self,
        *,
        settings: PlatformSettings | None = None,
        discovery: WebsiteDiscoveryService | None = None,
        crawler: SafeWebsiteCrawler | None = None,
        extractor: AICompanyExtractor | None = None,
        staging_root: Path | None = None,
        object_store: ObjectStorageClient | None = None,
        mirror_to_object_store: bool = False,
        extraction_version: str = STAGE2_EXTRACTION_VERSION,
    ) -> None:
        self._settings = settings or get_settings()
        self._discovery = discovery or WebsiteDiscoveryService()
        self._crawler = crawler or SafeWebsiteCrawler()
        self._extractor = extractor or AICompanyExtractor()
        base_staging = (staging_root or (REPO_ROOT / "data" / "staging")).resolve()
        self._enrichment_dir = (base_staging / "enrichment").resolve()
        self._enrichment_dir.mkdir(parents=True, exist_ok=True)
        self._object_store = object_store
        self._mirror_to_object_store = mirror_to_object_store
        self.extraction_version = extraction_version

    def _persist_evidence_artifact(
        self,
        *,
        observation: RawObservation,
        run_id: str,
        target_url: str | None,
        pages: list[CrawledPageArtifact],
        blocked_reason: str | None = None,
    ) -> str:
        safe_source = observation.source_key.replace("/", "_")
        safe_run = run_id.replace("/", "_")
        out_dir = (self._enrichment_dir / safe_source / safe_run).resolve()
        out_dir.mkdir(parents=True, exist_ok=True)
        file_path = out_dir / f"{observation.id}.json"

        payload = {
            "observation_id": str(observation.id),
            "source_key": observation.source_key,
            "source_channel": observation.source_channel,
            "extraction_version": self.extraction_version,
            "target_url": target_url,
            "blocked_reason": blocked_reason,
            "captured_at": datetime.now(timezone.utc).isoformat(),
            "pages": [
                {
                    "url": p.url,
                    "final_url": p.final_url,
                    "http_status": p.http_status,
                    "content_sha256": p.content_sha256,
                    "title": p.title,
                    "meta_description": p.meta_description,
                    "robots_allowed": p.robots_allowed,
                    "text_preview": p.text_content[:1500],
                }
                for p in pages
            ],
        }
        raw_bytes = json.dumps(payload, indent=2, ensure_ascii=False).encode("utf-8")
        file_path.write_bytes(raw_bytes)
        if self._mirror_to_object_store and self._object_store is not None:
            key = f"staging/enrichment/{safe_source}/{safe_run}/{observation.id}.json"
            return self._object_store.put_bytes(key, raw_bytes, content_type="application/json")
        return file_path.as_uri()

    async def enrich_observation(
        self,
        session: Session,
        observation: RawObservation,
        *,
        run_id: str,
        verify_website: bool = True,
        fail_on_ssrf: bool = True,
    ) -> EnrichmentResult:
        """Enrich one Stage 1 RawObservation cleanly without cross-source merging."""
        extracted = observation.payload_json.get("extracted") or {}
        raw = observation.payload_json.get("raw") or {}
        company_hint = (
            extracted.get("business_name")
            or raw.get("business_name")
            or raw.get("company_name")
            or raw.get("Nombre")
        )
        city_hint = extracted.get("city") or raw.get("city")
        state_hint = observation.state_code or extracted.get("state")

        candidate = None
        pages: list[CrawledPageArtifact] = []
        blocked_reason: str | None = None
        robots_allowed = True

        try:
            candidate = await self._discovery.discover_for_observation(
                company_name=str(company_hint) if company_hint else None,
                city=str(city_hint) if city_hint else None,
                state_code=str(state_hint) if state_hint else None,
                raw_payload=observation.payload_json,
                verify=verify_website,
            )
            if candidate is not None:
                try:
                    pages = await self._crawler.crawl_company_site(candidate.url)
                except BlockedAccessError as exc:
                    blocked_reason = redact_text(exc.message)
                    if "robots.txt" in blocked_reason.lower():
                        robots_allowed = False
                except ConnectorError as exc:
                    blocked_reason = redact_text(exc.message)
        except SSRFSecurityError:
            if fail_on_ssrf:
                raise
            blocked_reason = "SSRF security validation rejected target URL"

        evidence_uri = self._persist_evidence_artifact(
            observation=observation,
            run_id=run_id,
            target_url=candidate.url if candidate else None,
            pages=pages,
            blocked_reason=blocked_reason,
        )

        repo = EnrichmentRepository(session)
        crawl_evidence_row = None
        if candidate is not None:
            primary_page = pages[0] if pages else None
            content_sha = (
                primary_page.content_sha256
                if primary_page
                else repo.compute_content_sha256(blocked_reason or candidate.url)
            )
            crawl_evidence_row = repo.record_crawl_evidence(
                observation_id=observation.id,
                source_key=observation.source_key,
                target_url=candidate.url,
                final_url=primary_page.final_url if primary_page else candidate.url,
                domain=candidate.domain,
                http_status=(
                    primary_page.http_status
                    if primary_page
                    else (candidate.http_status or 0)
                ),
                content_type=primary_page.content_type if primary_page else None,
                content_sha256=content_sha,
                robots_allowed=robots_allowed,
                raw_storage_uri=evidence_uri,
                extracted_text_preview=primary_page.text_content[:1500] if primary_page else "",
                extraction_version=self.extraction_version,
                evidence_json={
                    "pages_crawled": len(pages),
                    "discovery_method": candidate.discovery_method,
                    "blocked_reason": blocked_reason,
                },
            )

        website_verified = bool(
            candidate and (candidate.verified or (pages and 200 <= pages[0].http_status < 400))
        )
        profile, llm_used, llm_model, prompt_version = await self._extractor.extract_profile(
            raw_payload=observation.payload_json,
            pages=pages,
            website_verified=website_verified,
        )

        enriched_row = repo.upsert_enriched_observation(
            observation_id=observation.id,
            crawl_evidence_id=crawl_evidence_row.id if crawl_evidence_row else None,
            source_key=observation.source_key,
            source_channel=observation.source_channel,
            run_id=run_id,
            extraction_version=self.extraction_version,
            llm_model=llm_model,
            prompt_version=prompt_version,
            canonical_domain=candidate.domain if candidate else None,
            website_url=candidate.url if candidate else None,
            website_verified=website_verified,
            company_name=profile.company_name,
            description=profile.summary,
            primary_industry=profile.primary_industry,
            taxonomy_code=profile.taxonomy_code,
            taxonomy_system=profile.taxonomy_system,
            sub_industries_json=list(profile.sub_industries),
            tech_stack_json=list(profile.tech_stack),
            leadership_cues_json=[c.model_dump() for c in profile.leadership_cues],
            business_contacts_json=[c.model_dump() for c in profile.business_contacts],
            overall_confidence=profile.overall_confidence,
            field_confidences_json=dict(profile.confidence_scores),
            enriched_payload_json=profile.model_dump(),
        )

        # Record field-level lineage in audit_compliance.field_provenance
        audit_repo = AuditProvenanceRepository(session)
        for field_name, conf in profile.confidence_scores.items():
            if conf > 0:
                audit_repo.record_provenance(
                    entity_type="stage2_enrichment",
                    entity_id=str(enriched_row.id),
                    field_name=field_name,
                    source_key=observation.source_key,
                    observation_id=observation.id,
                    extraction_version=self.extraction_version,
                    confidence=conf,
                )

        return EnrichmentResult(
            observation_id=observation.id,
            crawl_evidence_id=crawl_evidence_row.id if crawl_evidence_row else None,
            enriched_record_id=enriched_row.id,
            source_key=observation.source_key,
            source_channel=observation.source_channel,
            canonical_domain=candidate.domain if candidate else None,
            website_url=candidate.url if candidate else None,
            website_verified=website_verified,
            extraction_version=self.extraction_version,
            llm_used=llm_used,
            llm_model=llm_model,
            prompt_version=prompt_version,
            evidence_uri=evidence_uri,
            profile=profile,
        )

    async def enrich_pending_observations(
        self,
        session: Session,
        *,
        run_id: str,
        source_key: str | None = None,
        limit: int = 25,
        verify_website: bool = True,
    ) -> Stage2BatchSummary:
        """Process un-enriched Stage 1 RawObservations and capture isolated failures in DLQ."""
        repo = EnrichmentRepository(session)
        pending = repo.list_pending_raw_observations(
            extraction_version=self.extraction_version,
            source_key=source_key,
            limit=limit,
        )

        enriched_count = 0
        blocked_or_unverified = 0
        failed_count = 0
        llm_used_count = 0

        for obs in pending:
            try:
                res = await self.enrich_observation(
                    session,
                    obs,
                    run_id=run_id,
                    verify_website=verify_website,
                    fail_on_ssrf=True,
                )
                enriched_count += 1
                if not res.website_verified:
                    blocked_or_unverified += 1
                if res.llm_used:
                    llm_used_count += 1
            except Exception as exc:
                failed_count += 1
                DeadLetterRepository(session).record_failure(
                    stage_name="stage_2_enrichment",
                    source_key=obs.source_key,
                    error_type=type(exc).__name__,
                    error_message=redact_text(str(exc)),
                    run_id=run_id,
                    external_record_id=obs.external_record_id,
                )
                _logger.warning(
                    "Stage 2 enrichment failed for observation %s",
                    obs.id,
                    extra={"source": obs.source_key, "run_id": run_id},
                )

        return Stage2BatchSummary(
            run_id=run_id,
            extraction_version=self.extraction_version,
            observations_targeted=len(pending),
            enriched_count=enriched_count,
            blocked_or_unverified_count=blocked_or_unverified,
            failed_count=failed_count,
            llm_used_count=llm_used_count,
        )
