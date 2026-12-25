"""Run-scoped SearXNG evidence capture for companies missing websites."""
from __future__ import annotations

import asyncio
from dataclasses import asdict
import json

import httpx
from temporalio import activity

from packages.database.repositories.pipeline_runs import validate_run_id
from packages.database.transactions import transaction
from packages.enrichment.query_generator import DynamicSearXNGQueryGenerator
from packages.enrichment.schemas import Stage2OrganizationInput
from packages.infrastructure.config_manager import config_manager
from packages.infrastructure.db_connector import get_connection, release_connection
from packages.integrations.searxng import SearXNGClient, SearXNGError
from packages.agents.stage_3_identity import country_key


def _read_scope(scope_id: str, limit: int) -> tuple[list[dict], bool]:
    with transaction(get_connection, release_connection, read_only=True) as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT s.id, s.name, s.country, s.state, s.city, s.industry
            FROM staging_dataextraction.staging_companies s
            WHERE EXISTS (SELECT 1 FROM staging_dataextraction.pipeline_run_items m
                          WHERE m.run_id=%s AND m.company_id=s.id)
              AND (s.website IS NULL OR length(trim(s.website)) < 4)
              AND COALESCE(s.source,'') <> '100K_LOAD_BENCHMARK'
            ORDER BY s.id LIMIT %s
        """, (scope_id, limit + 1))
        rows = [dict(zip([c[0] for c in cur.description], row)) for row in cur.fetchall()]
    return rows[:limit], len(rows) > limit


def _completed(scope_id: str, company_id: str) -> dict[str, int]:
    with transaction(get_connection, release_connection, read_only=True) as conn, conn.cursor() as cur:
        cur.execute("""SELECT query_id,jsonb_array_length(hits)
            FROM staging_dataextraction.pipeline_discovery_queries WHERE run_id=%s AND company_id=%s""",
                    (scope_id, company_id))
        return dict(cur.fetchall())


def _save(scope_id: str, company_id: str, query, hits: list) -> None:
    # Store a bounded, explicitly unverified evidence set; never assign a website
    # solely because a search provider returned a URL.
    evidence = [{**asdict(hit), "title": hit.title[:512], "content": hit.content[:2048]} for hit in hits]
    with transaction(get_connection, release_connection) as conn, conn.cursor() as cur:
        cur.execute("""INSERT INTO staging_dataextraction.pipeline_discovery_queries
            (run_id,company_id,query_id,query_text,hits) VALUES (%s,%s,%s,%s,%s::jsonb)
            ON CONFLICT(run_id,company_id,query_id) DO NOTHING""",
                    (scope_id, company_id, query.query_id, query.query_text, json.dumps(evidence)))


@activity.defn(name="discover_scoped_websites")
async def discover_scoped_websites_activity(scope_id: str, limit: int, max_queries: int, hits_per_query: int) -> dict:
    validate_run_id(scope_id)
    policy = config_manager.get_scoped_pipeline_config()
    if not 1 <= limit <= policy["website_candidate_limit"] or not 1 <= max_queries <= 15 or not 1 <= hits_per_query <= 20:
        raise ValueError("Invalid scoped discovery policy")
    client = SearXNGClient()
    rows, truncated = await asyncio.to_thread(_read_scope, scope_id, limit)
    if not rows:
        return {"status": "SKIPPED", "reason": "No scoped companies missing websites", "queries_completed": 0}
    if not client.configured:
        return {"status": "BLOCKED", "reason": "SearXNG endpoint is not configured", "queries_completed": 0}
    generator = DynamicSearXNGQueryGenerator(max_queries_per_org=max_queries)
    completed = failed = hits_count = excluded = 0
    async with httpx.AsyncClient(timeout=client.timeout_seconds, trust_env=False) as http_client:
        for row in rows:
            country = country_key(row["country"])
            if country not in ("US", "MX") or not row["name"]:
                excluded += 1
                continue
            org = Stage2OrganizationInput(organization_id=row["id"], company_name=row["name"],
                                          country=country, state=row["state"], city=row["city"],
                                          business_category=row["industry"])
            cached = await asyncio.to_thread(_completed, scope_id, row["id"])
            for query in generator.generate_for_organization(org):
                if activity.in_activity():
                    activity.heartbeat({"scope_id": scope_id, "queries_completed": completed})
                if query.query_id in cached:
                    completed += 1
                    hits_count += cached[query.query_id]
                    continue
                try:
                    hits = await client.search(query.query_text, limit=hits_per_query,
                                               language=query.language, client=http_client)
                except SearXNGError:
                    failed += 1
                    activity.logger.warning("Scoped SearXNG query failed")
                    continue
                await asyncio.to_thread(_save, scope_id, row["id"], query, hits)
                completed += 1
                hits_count += len(hits)
    # Failed queries remain retryable, rather than permanently marked complete.
    if failed:
        raise RuntimeError("Scoped SearXNG discovery has failed queries; completed query evidence preserved")
    return {"status": "PARTIAL" if truncated or excluded else "COMPLETED",
            "companies_examined": len(rows), "companies_excluded": excluded, "scope_truncated": truncated,
            "queries_completed": completed, "search_hits": hits_count}
