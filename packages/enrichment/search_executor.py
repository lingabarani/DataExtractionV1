"""Stage 2 multi-query SearXNG executor, URL normalization, classification & persistence.

Selectively ported from dev/roshan `packages/agents/stage_2_enrichment/search_executor.py`
into DataExtraction's canonical `packages/enrichment/` architecture using `psycopg2`
(migration 033) + `packages.infrastructure.ssrf.is_safe_url` (no Alembic/ORM).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Protocol
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import httpx

from packages.enrichment.schemas import GeneratedSearXNGQuery
from packages.infrastructure.log_redaction import redact_text
from packages.infrastructure.ssrf import is_safe_url
from services.discovery.src.dataextraction_discovery.adapters.search.searxng_client import (
    SearXNGClient,
    SearXNGError,
    SearXNGSearchHit,
)

_TRACKING_QUERY_PARAMS: frozenset[str] = frozenset(
    {"utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content", "fbclid", "gclid"}
)
_SOCIAL_DOMAINS: frozenset[str] = frozenset(
    {"facebook.com", "instagram.com", "linkedin.com", "twitter.com", "x.com", "youtube.com", "tiktok.com"}
)
_DIRECTORY_DOMAINS: frozenset[str] = frozenset(
    {"yelp.com", "yellowpages.com", "manta.com", "mapquest.com", "foursquare.com", "tripadvisor.com", "paginasamarillas.com.mx"}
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
_THIRD_PARTY_DOMAINS = _SOCIAL_DOMAINS | _DIRECTORY_DOMAINS | _REGISTRY_DOMAINS | _CAREER_DOMAINS | _NEWS_DOMAINS


def extract_registered_domain(url: str) -> str:
    """Extract normalized hostname (strip leading www.) from a URL."""
    host = (urlparse(url).hostname or "").strip().lower()
    if host.startswith("www."):
        host = host[4:]
    return host


def is_third_party_domain(domain: str) -> bool:
    """Return True when domain belongs to known social/directory/registry/news/career hosts."""
    dom = domain.lower().strip()
    return dom in _THIRD_PARTY_DOMAINS or any(dom.endswith(f".{d}") for d in _THIRD_PARTY_DOMAINS)


def normalize_search_result_url(raw_url: str, *, check_dns: bool = True) -> str:
    """Validate public HTTP(S) URL via canonical SSRF guard and strip tracking params."""
    candidate = raw_url.strip()
    safe, reason = is_safe_url(candidate, check_dns=check_dns)
    if not safe:
        raise ValueError(f"SSRF blocked URL: {reason}")
    parsed = urlparse(candidate)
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
        return "website_candidate"
    return "third_party_mention"


@dataclass(frozen=True)
class StoredSearchQuery:
    id: str
    organization_id: str
    query_id: str
    query_category: str
    query_text: str
    language: str
    execution_status: str = "pending"
    attempts: int = 0
    result_count: int = 0
    last_error: str | None = None


@dataclass(frozen=True)
class StoredSearchResult:
    id: str
    organization_id: str
    normalized_url: str
    url_sha256: str
    domain: str
    result_class: str
    title: str
    snippet: str
    engine: str | None = None


@dataclass(frozen=True)
class MultiQueryExecutionOutcome:
    """Summary of bounded SearXNG multi-query execution for one organization."""

    queries_total: int
    queries_completed: int
    queries_failed: int
    results_discovered: int
    results: tuple[StoredSearchResult, ...]


class Stage2SearchLedger(Protocol):
    """Persistence contract for Stage 2 multi-query checkpoints and results (migration 033)."""

    def upsert_search_queries(
        self,
        *,
        organization_id: str,
        raw_observation_id: str | None,
        run_id: str,
        queries: Sequence[dict[str, Any]],
    ) -> None: ...

    def list_pending_search_queries(self, organization_id: str) -> list[StoredSearchQuery]: ...

    def mark_search_query_status(
        self,
        query_row: StoredSearchQuery,
        *,
        execution_status: str,
        result_count: int,
        last_error: str | None,
    ) -> None: ...

    def upsert_search_result_and_link(
        self,
        *,
        organization_id: str,
        query_record_id: str,
        query_category: str,
        normalized_url: str,
        domain: str,
        result_class: str,
        title: str,
        snippet: str,
        engine: str | None,
        rank: int,
    ) -> None: ...

    def list_search_results_for_organization(self, organization_id: str) -> list[StoredSearchResult]: ...

    def upsert_organization_checkpoint(
        self,
        *,
        organization_id: str,
        raw_observation_id: str | None,
        run_id: str,
        extraction_version: str,
        status: str,
        queries_total: int,
        queries_completed: int,
        queries_failed: int,
        results_discovered: int,
    ) -> None: ...


class InMemoryStage2SearchLedger:
    """In-memory Stage 2 ledger for deterministic unit tests."""

    def __init__(self) -> None:
        self.queries: dict[tuple[str, str], StoredSearchQuery] = {}
        self.results: dict[tuple[str, str], StoredSearchResult] = {}
        self.links: set[tuple[str, str]] = set()
        self.checkpoints: dict[tuple[str, str], dict[str, Any]] = {}

    def upsert_search_queries(
        self,
        *,
        organization_id: str,
        raw_observation_id: str | None,
        run_id: str,
        queries: Sequence[dict[str, Any]],
    ) -> None:
        for q in queries:
            qid = str(q["query_id"])
            key = (organization_id, qid)
            if key not in self.queries:
                self.queries[key] = StoredSearchQuery(
                    id=str(uuid.uuid4()),
                    organization_id=organization_id,
                    query_id=qid,
                    query_category=str(q["query_category"]),
                    query_text=str(q["query_text"]),
                    language=str(q.get("language") or "en"),
                    execution_status=str(q.get("execution_status") or "pending"),
                )

    def list_pending_search_queries(self, organization_id: str) -> list[StoredSearchQuery]:
        return [
            row
            for (org_id, _), row in self.queries.items()
            if org_id == organization_id and row.execution_status in {"pending", "failed"}
        ]

    def mark_search_query_status(
        self,
        query_row: StoredSearchQuery,
        *,
        execution_status: str,
        result_count: int,
        last_error: str | None,
    ) -> None:
        key = (query_row.organization_id, query_row.query_id)
        self.queries[key] = StoredSearchQuery(
            id=query_row.id,
            organization_id=query_row.organization_id,
            query_id=query_row.query_id,
            query_category=query_row.query_category,
            query_text=query_row.query_text,
            language=query_row.language,
            execution_status=execution_status,
            attempts=query_row.attempts + 1,
            result_count=result_count,
            last_error=last_error,
        )

    def upsert_search_result_and_link(
        self,
        *,
        organization_id: str,
        query_record_id: str,
        query_category: str,
        normalized_url: str,
        domain: str,
        result_class: str,
        title: str,
        snippet: str,
        engine: str | None,
        rank: int,
    ) -> None:
        url_sha = hashlib.sha256(normalized_url.encode("utf-8")).hexdigest()
        key = (organization_id, url_sha)
        if key not in self.results:
            self.results[key] = StoredSearchResult(
                id=str(uuid.uuid4()),
                organization_id=organization_id,
                normalized_url=normalized_url,
                url_sha256=url_sha,
                domain=domain,
                result_class=result_class,
                title=title[:500],
                snippet=snippet,
                engine=engine,
            )
        self.links.add((query_record_id, self.results[key].id))

    def list_search_results_for_organization(self, organization_id: str) -> list[StoredSearchResult]:
        return [res for (org_id, _), res in self.results.items() if org_id == organization_id]

    def upsert_organization_checkpoint(
        self,
        *,
        organization_id: str,
        raw_observation_id: str | None,
        run_id: str,
        extraction_version: str,
        status: str,
        queries_total: int,
        queries_completed: int,
        queries_failed: int,
        results_discovered: int,
    ) -> None:
        self.checkpoints[(organization_id, extraction_version)] = {
            "organization_id": organization_id,
            "raw_observation_id": raw_observation_id,
            "run_id": run_id,
            "extraction_version": extraction_version,
            "status": status,
            "queries_total": queries_total,
            "queries_completed": queries_completed,
            "queries_failed": queries_failed,
            "results_discovered": results_discovered,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }


class PostgresStage2SearchLedger:
    """PostgreSQL-backed Stage 2 ledger writing to staging_dataextraction (migration 033)."""

    def __init__(self, conn: Any) -> None:
        self._conn = conn

    def upsert_search_queries(
        self,
        *,
        organization_id: str,
        raw_observation_id: str | None,
        run_id: str,
        queries: Sequence[dict[str, Any]],
    ) -> None:
        with self._conn.cursor() as cur:
            for q in queries:
                cur.execute(
                    """
                    INSERT INTO staging_dataextraction.stage2_search_queries (
                        organization_id, raw_observation_id, run_id, query_id,
                        query_category, query_text, priority, country, language, execution_status
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (organization_id, query_id) DO NOTHING
                    """,
                    (
                        organization_id,
                        raw_observation_id,
                        run_id,
                        q["query_id"],
                        q["query_category"],
                        q["query_text"],
                        int(q.get("priority", 5)),
                        q["country"],
                        q.get("language", "en"),
                        q.get("execution_status", "pending"),
                    ),
                )
        self._conn.commit()

    def list_pending_search_queries(self, organization_id: str) -> list[StoredSearchQuery]:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                SELECT id::text, organization_id, query_id, query_category, query_text,
                       language, execution_status, attempts, result_count, last_error
                FROM staging_dataextraction.stage2_search_queries
                WHERE organization_id = %s AND execution_status IN ('pending', 'failed')
                ORDER BY priority ASC, created_at ASC
                """,
                (organization_id,),
            )
            return [
                StoredSearchQuery(
                    id=r[0],
                    organization_id=r[1],
                    query_id=r[2],
                    query_category=r[3],
                    query_text=r[4],
                    language=r[5],
                    execution_status=r[6],
                    attempts=r[7],
                    result_count=r[8],
                    last_error=r[9],
                )
                for r in cur.fetchall()
            ]

    def mark_search_query_status(
        self,
        query_row: StoredSearchQuery,
        *,
        execution_status: str,
        result_count: int,
        last_error: str | None,
    ) -> None:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                UPDATE staging_dataextraction.stage2_search_queries
                SET execution_status = %s,
                    attempts = attempts + 1,
                    result_count = %s,
                    last_error = %s,
                    executed_at = NOW(),
                    updated_at = NOW()
                WHERE id = %s::uuid
                """,
                (execution_status, result_count, last_error, query_row.id),
            )
        self._conn.commit()

    def upsert_search_result_and_link(
        self,
        *,
        organization_id: str,
        query_record_id: str,
        query_category: str,
        normalized_url: str,
        domain: str,
        result_class: str,
        title: str,
        snippet: str,
        engine: str | None,
        rank: int,
    ) -> None:
        url_sha = hashlib.sha256(normalized_url.encode("utf-8")).hexdigest()
        with self._conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO staging_dataextraction.stage2_search_results (
                    organization_id, normalized_url, url_sha256, domain,
                    result_class, title, snippet, engine, metadata_json
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                ON CONFLICT (organization_id, url_sha256) DO UPDATE
                SET updated_at = NOW()
                RETURNING id::text
                """,
                (
                    organization_id,
                    normalized_url[:1000],
                    url_sha,
                    domain[:255],
                    result_class,
                    (title or "")[:500],
                    snippet or "",
                    engine,
                    json.dumps({}),
                ),
            )
            result_id = cur.fetchone()[0]
            cur.execute(
                """
                INSERT INTO staging_dataextraction.stage2_query_result_links (
                    query_record_id, result_record_id, query_category, rank
                ) VALUES (%s::uuid, %s::uuid, %s, %s)
                ON CONFLICT (query_record_id, result_record_id) DO NOTHING
                """,
                (query_record_id, result_id, query_category, rank),
            )
        self._conn.commit()

    def list_search_results_for_organization(self, organization_id: str) -> list[StoredSearchResult]:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                SELECT id::text, organization_id, normalized_url, url_sha256,
                       domain, result_class, title, snippet, engine
                FROM staging_dataextraction.stage2_search_results
                WHERE organization_id = %s
                ORDER BY created_at ASC
                """,
                (organization_id,),
            )
            return [
                StoredSearchResult(
                    id=r[0],
                    organization_id=r[1],
                    normalized_url=r[2],
                    url_sha256=r[3],
                    domain=r[4],
                    result_class=r[5],
                    title=r[6],
                    snippet=r[7],
                    engine=r[8],
                )
                for r in cur.fetchall()
            ]

    def upsert_organization_checkpoint(
        self,
        *,
        organization_id: str,
        raw_observation_id: str | None,
        run_id: str,
        extraction_version: str,
        status: str,
        queries_total: int,
        queries_completed: int,
        queries_failed: int,
        results_discovered: int,
    ) -> None:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO staging_dataextraction.stage2_organization_checkpoints (
                    organization_id, raw_observation_id, extraction_version, run_id,
                    status, queries_total, queries_completed, queries_failed, results_discovered
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (organization_id, extraction_version) DO UPDATE
                SET run_id = EXCLUDED.run_id,
                    status = EXCLUDED.status,
                    queries_total = EXCLUDED.queries_total,
                    queries_completed = EXCLUDED.queries_completed,
                    queries_failed = EXCLUDED.queries_failed,
                    results_discovered = EXCLUDED.results_discovered,
                    updated_at = NOW()
                """,
                (
                    organization_id,
                    raw_observation_id,
                    extraction_version,
                    run_id,
                    status,
                    queries_total,
                    queries_completed,
                    queries_failed,
                    results_discovered,
                ),
            )
        self._conn.commit()


class SearXNGMultiQueryExecutor:
    """Executes GeneratedSearXNGQuery batches with checkpoints, concurrency limits, and result linking."""

    def __init__(
        self,
        searxng_client: SearXNGClient,
        *,
        max_concurrency: int = 3,
        max_retries: int = 1,
        hits_per_query: int = 6,
        check_dns: bool = True,
    ) -> None:
        self._client = searxng_client
        self._max_concurrency = max(1, int(max_concurrency))
        self._max_retries = max(0, int(max_retries))
        self._hits_per_query = max(1, int(hits_per_query))
        self._check_dns = check_dns

    async def execute_for_organization(
        self,
        ledger: Stage2SearchLedger,
        *,
        organization_id: Any,
        raw_observation_id: Any | None,
        run_id: str,
        queries: Sequence[GeneratedSearXNGQuery],
        verified_domain: str | None = None,
        extraction_version: str = "2.0.0",
    ) -> MultiQueryExecutionOutcome:
        """Persist query checkpoints, run pending/failed queries, and store deduplicated linked hits."""
        org_id_str = str(organization_id)
        raw_id_str = str(raw_observation_id) if raw_observation_id is not None else None
        ledger.upsert_search_queries(
            organization_id=org_id_str,
            raw_observation_id=raw_id_str,
            run_id=run_id,
            queries=[q.model_dump() for q in queries],
        )
        pending_rows = ledger.list_pending_search_queries(org_id_str)

        sem = asyncio.Semaphore(self._max_concurrency)
        fetched_by_qid: dict[str, tuple[StoredSearchQuery, list[SearXNGSearchHit] | None, str | None]] = {}

        async def _run_one(q_row: StoredSearchQuery, http_client: httpx.AsyncClient) -> None:
            async with sem:
                last_err: str | None = None
                for attempt in range(self._max_retries + 1):
                    try:
                        hits = await self._client.search(
                            q_row.query_text,
                            limit=self._hits_per_query,
                            language=q_row.language,
                            client=http_client,
                            check_dns=self._check_dns,
                        )
                        fetched_by_qid[q_row.query_id] = (q_row, hits, None)
                        return
                    except SearXNGError as exc:
                        last_err = redact_text(str(exc))
                        if not exc.retryable or attempt >= self._max_retries:
                            break
                        await asyncio.sleep(0.1 * (2**attempt))
                fetched_by_qid[q_row.query_id] = (q_row, None, last_err or "SearXNG query failed")

        if pending_rows:
            async with httpx.AsyncClient(
                timeout=self._client.timeout_seconds,
                transport=self._client._transport,
            ) as shared_client:
                await asyncio.gather(*[_run_one(row, shared_client) for row in pending_rows])

        for q_row, hits, err in fetched_by_qid.values():
            if hits is None:
                ledger.mark_search_query_status(
                    q_row,
                    execution_status="failed",
                    result_count=0,
                    last_error=err,
                )
                continue

            saved_cnt = 0
            for rank_idx, hit in enumerate(hits, start=1):
                try:
                    norm_url = normalize_search_result_url(hit.url, check_dns=self._check_dns)
                except ValueError:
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
                ledger.upsert_search_result_and_link(
                    organization_id=org_id_str,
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

            ledger.mark_search_query_status(
                q_row,
                execution_status="completed",
                result_count=saved_cnt,
                last_error=None,
            )

        all_results = ledger.list_search_results_for_organization(org_id_str)
        all_pending_after = ledger.list_pending_search_queries(org_id_str)
        failed_cnt = sum(1 for r in all_pending_after if r.execution_status == "failed")
        total_cnt = max(len(queries), len(pending_rows))
        completed_cnt = max(0, total_cnt - len(all_pending_after))

        ledger.upsert_organization_checkpoint(
            organization_id=org_id_str,
            raw_observation_id=raw_id_str,
            run_id=run_id,
            extraction_version=extraction_version,
            status="search_completed" if failed_cnt == 0 else "partial",
            queries_total=total_cnt,
            queries_completed=completed_cnt,
            queries_failed=failed_cnt,
            results_discovered=len(all_results),
        )
        return MultiQueryExecutionOutcome(
            queries_total=total_cnt,
            queries_completed=completed_cnt,
            queries_failed=failed_cnt,
            results_discovered=len(all_results),
            results=tuple(all_results),
        )
