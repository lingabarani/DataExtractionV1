"""Stage 2 Phase 2B/2C: Multi-query SearXNG executor, URL normalization, classification & persistence."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import httpx
from sqlalchemy.orm import Session

from packages.agents.stage_1_discovery.base_connector import (
    AsyncRateLimiter,
    validate_public_https_url,
)
from packages.agents.stage_2_enrichment.schemas import GeneratedSearXNGQuery
from packages.agents.stage_2_enrichment.website_discovery import (
    _DIRECTORY_DOMAINS,
    _SOCIAL_DOMAINS,
    extract_registered_domain,
    is_third_party_domain,
)
from packages.core.exceptions import ConnectorError, SSRFSecurityError
from packages.core.logging import redact_text
from packages.database.models.enrichment import Stage2SearchQuery, Stage2SearchResult
from packages.database.repositories.enrichment import EnrichmentRepository
from packages.integrations.searxng import SearXNGClient, SearXNGSearchHit

_TRACKING_QUERY_PARAMS: frozenset[str] = frozenset(
    {"utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content", "fbclid", "gclid"}
)
_REGISTRY_DOMAINS: frozenset[str] = frozenset(
    {"sec.gov", "bbb.org", "siem.gob.mx", "gob.mx", "opencorporates.com", "dnb.com"}
)
_CAREER_DOMAINS: frozenset[str] = frozenset(
    {"indeed.com", "glassdoor.com", "occ.com.mx", "computrabajo.com", "greenhouse.io", "lever.co"}
)
_NEWS_DOMAINS: frozenset[str] = frozenset(
    {"reuters.com", "apnews.com", "prnewswire.com", "businesswire.com", "globenewswire.com", "forbes.com"}
)


def normalize_search_result_url(raw_url: str) -> str:
    """Validate public HTTPS URL and strip tracking query params and fragments."""
    safe = validate_public_https_url(raw_url.strip())
    parsed = urlparse(safe)
    clean_qs = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=False)
        if k.lower() not in _TRACKING_QUERY_PARAMS
    ]
    path = parsed.path or "/"
    return urlunparse(
        (parsed.scheme.lower(), parsed.netloc.lower(), path, "", urlencode(clean_qs), "")
    )


def classify_search_result(
    normalized_url: str,
    *,
    domain: str,
    query_category: str,
    verified_domain: str | None = None,
) -> str:
    """Classify a normalized SearXNG hit into official_website, social_profile, directory, or third-party."""
    dom = domain.lower()
    if verified_domain and dom == verified_domain.lower() and not is_third_party_domain(dom):
        return "official_website"
    if dom in _SOCIAL_DOMAINS or any(dom.endswith(f".{s}") for s in _SOCIAL_DOMAINS):
        return "social_profile"
    if dom in _REGISTRY_DOMAINS or dom.endswith(".gov") or dom.endswith(".gob.mx"):
        return "registry_directory"
    if dom in _CAREER_DOMAINS or query_category == "recruitment":
        return "careers_board"
    if dom in _NEWS_DOMAINS or query_category == "news":
        return "news_press"
    if dom in _DIRECTORY_DOMAINS or any(dom.endswith(f".{d}") for d in _DIRECTORY_DOMAINS):
        return "directory"
    if not is_third_party_domain(dom) and query_category in {
        "company_profile",
        "products",
        "services",
        "contact_details",
        "leadership",
    }:
        return "official_website"
    return "third_party_mention"


@dataclass(frozen=True)
class MultiQueryExecutionOutcome:
    """Summary of bounded SearXNG multi-query execution for one organization."""

    queries_total: int
    queries_completed: int
    queries_failed: int
    results_discovered: int
    results: tuple[Stage2SearchResult, ...]


class SearXNGMultiQueryExecutor:
    """Executes GeneratedSearXNGQuery batches with checkpoints, rate limits, and result linking."""

    def __init__(
        self,
        searxng_client: SearXNGClient,
        *,
        max_concurrency: int = 3,
        rate_limit_rps: float = 2.0,
        max_retries: int = 1,
        hits_per_query: int = 6,
    ) -> None:
        self._client = searxng_client
        self._max_concurrency = max(1, int(max_concurrency))
        self._limiter = AsyncRateLimiter(rate_limit_rps)
        self._max_retries = max(0, int(max_retries))
        self._hits_per_query = max(1, int(hits_per_query))

    async def execute_for_organization(
        self,
        session: Session,
        *,
        organization_id: Any,
        raw_observation_id: Any | None,
        run_id: str,
        queries: Sequence[GeneratedSearXNGQuery],
        verified_domain: str | None = None,
        extraction_version: str = "2.0.0",
    ) -> MultiQueryExecutionOutcome:
        """Persist query checkpoints, run pending/failed queries, and store deduplicated linked hits."""
        repo = EnrichmentRepository(session)
        repo.upsert_search_queries(
            organization_id=organization_id,
            raw_observation_id=raw_observation_id,
            run_id=run_id,
            queries=[q.model_dump() for q in queries],
        )
        pending_rows = repo.list_pending_search_queries(organization_id)

        sem = asyncio.Semaphore(self._max_concurrency)
        fetched_by_qid: dict[str, tuple[Stage2SearchQuery, list[SearXNGSearchHit] | None, str | None]] = {}

        async def _run_one(q_row: Stage2SearchQuery, http_client: httpx.AsyncClient) -> None:
            async with sem:
                last_err: str | None = None
                for attempt in range(self._max_retries + 1):
                    await self._limiter.acquire()
                    try:
                        hits = await self._client.search(
                            q_row.query_text,
                            limit=self._hits_per_query,
                            language=q_row.language,
                            client=http_client,
                        )
                        fetched_by_qid[q_row.query_id] = (q_row, hits, None)
                        return
                    except ConnectorError as exc:
                        last_err = redact_text(str(exc))
                        if not exc.retryable or attempt >= self._max_retries:
                            break
                        await asyncio.sleep(0.1 * (2**attempt))
                fetched_by_qid[q_row.query_id] = (q_row, None, last_err or "SearXNG query failed")

        if pending_rows:
            async with httpx.AsyncClient(
                timeout=10.0, transport=self._client._transport
            ) as shared_client:
                await asyncio.gather(*[_run_one(row, shared_client) for row in pending_rows])

        for q_row, hits, err in fetched_by_qid.values():
            if hits is None:
                repo.mark_search_query_status(
                    q_row,
                    execution_status="failed",
                    result_count=0,
                    last_error=err,
                )
                continue

            saved_cnt = 0
            for rank_idx, hit in enumerate(hits, start=1):
                try:
                    norm_url = normalize_search_result_url(hit.url)
                except SSRFSecurityError:
                    continue
                dom = extract_registered_domain(norm_url)
                if not dom:
                    continue
                r_class = classify_search_result(
                    norm_url,
                    domain=dom,
                    query_category=q_row.query_category,
                    verified_domain=verified_domain,
                )
                repo.upsert_search_result_and_link(
                    organization_id=organization_id,
                    query_record_id=q_row.id,
                    query_category=q_row.query_category,
                    normalized_url=norm_url,
                    domain=dom,
                    result_class=r_class,
                    title=hit.title,
                    snippet=hit.content,
                    engine=hit.engine,
                    rank=rank_idx,
                )
                saved_cnt += 1

            repo.mark_search_query_status(
                q_row,
                execution_status="completed",
                result_count=saved_cnt,
                last_error=None,
            )

        all_results = repo.list_search_results_for_organization(organization_id)
        all_pending_after = repo.list_pending_search_queries(organization_id)
        failed_cnt = sum(1 for r in all_pending_after if r.execution_status == "failed")
        total_cnt = max(len(queries), len(pending_rows))
        completed_cnt = max(0, total_cnt - len(all_pending_after))

        repo.upsert_organization_checkpoint(
            organization_id=organization_id,
            raw_observation_id=raw_observation_id,
            run_id=run_id,
            extraction_version=extraction_version,
            status="search_completed" if failed_cnt == 0 else "partial",
            queries_total=total_cnt,
            queries_completed=completed_cnt,
            queries_failed=failed_cnt,
            results_discovered=len(all_results),
        )
        session.flush()
        return MultiQueryExecutionOutcome(
            queries_total=total_cnt,
            queries_completed=completed_cnt,
            queries_failed=failed_cnt,
            results_discovered=len(all_results),
            results=tuple(all_results),
        )
