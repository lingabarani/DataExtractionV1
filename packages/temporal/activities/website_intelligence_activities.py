"""
DataExtraction — Agent 8: Website Intelligence & Enrichment Temporal Activities
================================================================================
Enterprise Temporal activities orchestrating:
1. Candidate domain resolution and deduplication from Agent 1 & Agent 2 staging observations.
2. SSRF-safe DNS, SSL, and HTTP redirect verification.
3. Internal multi-page website crawling respecting robots.txt.
4. Field-level cross-verification & conflict auditing against website evidence.
5. Passive technology stack discovery.
6. C-suite executive and contact channel discovery.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import socket
import ssl
import sys
import time
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import httpx
from temporalio import activity

_REPO_ROOT = Path(__file__).resolve().parents[3]
_GMAPS_SRC = _REPO_ROOT / "packages" / "scrapers" / "google_maps" / "src"
for p in [str(_REPO_ROOT), str(_REPO_ROOT / "packages"), str(_GMAPS_SRC)]:
    if p not in sys.path:
        sys.path.insert(0, p)

from packages.infrastructure.db_connector import get_connection, release_connection
from packages.core.exceptions import DatabaseUnavailableError
from packages.agents.stage_2_enrichment import observed_field_evidence
from packages.core.logging import get_structured_logger
from packages.infrastructure.ssrf import is_safe_url
from packages.scrapers.google_maps.src.gmaps_scraper.website.crawler import SafeWebsiteCrawler, PageResponse
from packages.scrapers.google_maps.src.gmaps_scraper.website.extractor import WebsiteExtractor
from packages.scrapers.google_maps.services.taxonomy import ServiceTaxonomyClassifier
from packages.discovery.robots import get_robots
from packages.enrichment.website.tech_stack import TechStackDetector
from packages.enrichment.website.verifier import FieldCrossVerifier
from packages.enrichment.website.csuite_extractor import CSuiteExtractor
from packages.scrapers.google_maps.deep_place import regex_contacts

logger = get_structured_logger("activities.website_intelligence")


def _safe_heartbeat(payload: Any) -> None:
    try:
        activity.heartbeat(payload)
    except Exception:
        pass


def _clean_domain(url_or_domain: str) -> Optional[str]:
    if not url_or_domain or not isinstance(url_or_domain, str):
        return None
    cleaned = url_or_domain.strip().lower()
    if not cleaned.startswith(("http://", "https://")):
        cleaned = "https://" + cleaned
    try:
        parsed = urllib.parse.urlsplit(cleaned)
        host = (parsed.hostname or "").strip()
        if host.startswith("www."):
            host = host[4:]
        return host if ("." in host and not host.endswith(".")) else None
    except Exception:
        return None


@activity.defn(name="run_website_candidate_resolution")
async def run_website_candidate_resolution_activity(
    batch_id: str,
    limit: Optional[int] = None,
    scope_id: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """
    Extracts and deduplicates website domain candidates from Agent 1 (Registry)
    and Agent 2 (Geospatial/OSM) staging tables.
    """
    _safe_heartbeat({"stage": "resolving_candidates", "batch_id": batch_id})
    conn = get_connection()
    if not conn:
        raise DatabaseUnavailableError("Database unavailable for website candidate resolution")

    eff_limit = limit or 50
    if eff_limit <= 0 or eff_limit > 10000:
        release_connection(conn)
        raise ValueError("Website candidate limit outside supported bounded range")
    candidates: List[Dict[str, Any]] = []
    seen_domains: Set[str] = set()

    try:
        with conn.cursor() as cur:
            # Gather candidates from staging_companies across both Agent 1 and Agent 2
            from packages.database.repositories.pipeline_runs import scope_predicate, STAGING_TABLE
            scope_sql, scope_params = scope_predicate(STAGING_TABLE, scope_id)
            cur.execute(
                f"""
                SELECT id, name, website, phone, email,
                       COALESCE(raw_payload->>'formatted_address', raw_payload->>'address', '') as address,
                       city, state, zip_code, source, raw_payload->>'cid' as cid
                FROM staging_dataextraction.staging_companies
                WHERE website IS NOT NULL
                  AND LENGTH(TRIM(website)) > 3
                  {scope_sql}
                ORDER BY updated_at DESC, id
                LIMIT %s
                """,
                (*scope_params, eff_limit * 2),
            )
            for (c_id, name, web, phone, email, addr, city, state, zip_code, src, cid) in cur.fetchall():
                domain = _clean_domain(web)
                if domain and domain not in seen_domains:
                    seen_domains.add(domain)
                    candidates.append({
                        "company_id": c_id,
                        "place_id": cid or c_id,
                        "name": name,
                        "website": web,
                        "domain": domain,
                        "phone": phone,
                        "email": email,
                        "address": addr,
                        "city": city,
                        "state": state,
                        "postal_code": zip_code,
                        "source": src,
                    })
                if len(candidates) >= eff_limit:
                    break

            # If more slots available, also check place_details
            if scope_id is None and len(candidates) < eff_limit:
                cur.execute(
                    """
                    SELECT place_id, name, website, phone, address, city, region, postal_code
                    FROM staging_dataextraction.place_details
                    WHERE website IS NOT NULL
                      AND LENGTH(TRIM(website)) > 3
                    ORDER BY scraped_at DESC
                    LIMIT %s
                    """,
                    (eff_limit - len(candidates),),
                )
                for (pid, name, web, phone, addr, city, region, zip_c) in cur.fetchall():
                    domain = _clean_domain(web)
                    if domain and domain not in seen_domains:
                        seen_domains.add(domain)
                        candidates.append({
                            "company_id": None,
                            "place_id": pid,
                            "name": name,
                            "website": web,
                            "domain": domain,
                            "phone": phone,
                            "email": None,
                            "address": addr,
                            "city": city,
                            "state": region,
                            "postal_code": zip_c,
                            "source": "GOOGLE_MAPS",
                        })
                    if len(candidates) >= eff_limit:
                        break

    except Exception as exc:
        logger.exception("Failed querying website candidates")
        raise
    finally:
        release_connection(conn)

    logger.info("Resolved %d deduplicated website candidates for batch %s", len(candidates), batch_id)
    return candidates


@activity.defn(name="run_website_verification")
async def run_website_verification_activity(
    candidates: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """
    Performs SSRF-safe DNS resolution, SSL handshake, and HTTP reachability checks.
    Persists audit records into `staging_dataextraction.website_verifications`.
    Returns list of verified reachable candidates.
    """
    _safe_heartbeat({"stage": "verifying_domains", "total": len(candidates)})
    verified_candidates: List[Dict[str, Any]] = []
    ver_rows = []

    for idx, c in enumerate(candidates, 1):
        domain = c.get("domain")
        raw_url = c.get("website")
        if not raw_url:
            try:
                from packages.scrapers.google_maps.src.gmaps_scraper.website.discovery import (
                    build_default_website_discoverer,
                )
                discovered_url, _disc_method = await build_default_website_discoverer().discover_candidate(c)
                if discovered_url:
                    raw_url = discovered_url
                    c["website"] = discovered_url
                    c["discovery_method"] = _disc_method
            except Exception as disc_exc:
                logger.debug("Website discovery fallback skipped for %s: %s", domain, disc_exc)
        if not domain:
            continue
        raw_url = raw_url or f"https://{domain}"
        if not raw_url.startswith(("http://", "https://")):
            raw_url = f"https://{domain}"

        _safe_heartbeat({"stage": "verifying_domain", "domain": domain, "index": idx, "total": len(candidates)})

        # 1. SSRF Safety Check
        is_safe, ssrf_reason = is_safe_url(raw_url)
        if not is_safe:
            logger.warning("SSRF check rejected URL %s: %s", raw_url, ssrf_reason)
            ver_rows.append((
                domain, c.get("company_id"), c.get("place_id"), raw_url, None, 0,
                False, False, False, False, None, 0, json.dumps([]), f"SSRF blocked: {ssrf_reason}"
            ))
            continue

        # 2. DNS Resolution
        ip_addr = None
        dns_ok = False
        try:
            addrinfo = await asyncio.to_thread(socket.getaddrinfo, domain, 443, socket.AF_UNSPEC, socket.SOCK_STREAM)
            if addrinfo:
                ip_addr = addrinfo[0][4][0]
                dns_ok = True
        except Exception as dns_exc:
            logger.debug("DNS lookup failed for %s: %s", domain, dns_exc)

        if not dns_ok:
            ver_rows.append((
                domain, c.get("company_id"), c.get("place_id"), raw_url, None, 0,
                False, False, False, False, None, 0, json.dumps([]), "DNS resolution failed"
            ))
            continue

        # 3. HTTP Reachability & SSL Handshake
        http_status = 0
        final_url = raw_url
        is_reachable = False
        has_ssl = raw_url.startswith("https://")
        redirects = []
        resp_time_ms = 0
        error_msg = None

        t0 = time.time()
        try:
            async with httpx.AsyncClient(timeout=10.0, follow_redirects=False, trust_env=False) as client:
                cur_url = raw_url
                resp = None
                for _hop in range(4):
                    hop_safe, hop_reason = is_safe_url(cur_url, check_dns=True)
                    if not hop_safe:
                        raise httpx.RequestError(f"SSRF blocked redirect target: {hop_reason}")
                    async with client.stream(
                        "GET",
                        cur_url,
                        headers={"User-Agent": "Mozilla/5.0 (compatible; DataExtractionBot/2.0)"},
                    ) as resp:
                        if resp.status_code in (301, 302, 303, 307, 308):
                            loc = resp.headers.get("location")
                            if not loc:
                                break
                            redirects.append({"url": str(resp.url), "status": resp.status_code})
                            from urllib.parse import urljoin
                            cur_url = urljoin(str(resp.url), loc)
                            continue
                        # Read bounded preview only (avoid unbounded memory buffering on verification)
                        read_bytes = 0
                        async for chunk in resp.aiter_bytes():
                            read_bytes += len(chunk)
                            if read_bytes >= 65_536:
                                break
                        break
                if resp is None:
                    raise httpx.RequestError("No HTTP response received")
                resp_time_ms = int((time.time() - t0) * 1000)
                http_status = resp.status_code
                final_url = str(resp.url)
                is_reachable = (200 <= http_status < 300)
                has_ssl = final_url.startswith("https://")
        except Exception as http_exc:
            error_msg = str(http_exc)[:200]
            resp_time_ms = int((time.time() - t0) * 1000)

        ver_rows.append((
            domain, c.get("company_id"), c.get("place_id"), raw_url, final_url, http_status,
            is_reachable, has_ssl, has_ssl, dns_ok, ip_addr, resp_time_ms, json.dumps(redirects), error_msg
        ))

        if is_reachable:
            verified_candidates.append({
                **c,
                "final_url": final_url,
                "has_ssl": has_ssl,
            })

    # Persist verification records
    conn = get_connection() if ver_rows else None
    if ver_rows and conn is None:
        raise DatabaseUnavailableError("Database unavailable for website verification")
    if conn and ver_rows:
        try:
            with conn.cursor() as cur:
                from psycopg2.extras import execute_values
                execute_values(
                    cur,
                    """
                    INSERT INTO staging_dataextraction.website_verifications (
                        domain, company_id, place_id, input_url, final_url, http_status,
                        is_reachable, is_secure, has_ssl, dns_resolves, ip_address,
                        response_time_ms, redirect_chain, error_message, verified_at
                    ) VALUES %s
                    ON CONFLICT (domain) DO UPDATE SET
                        final_url = EXCLUDED.final_url,
                        http_status = EXCLUDED.http_status,
                        is_reachable = EXCLUDED.is_reachable,
                        is_secure = EXCLUDED.is_secure,
                        has_ssl = EXCLUDED.has_ssl,
                        dns_resolves = EXCLUDED.dns_resolves,
                        ip_address = EXCLUDED.ip_address,
                        response_time_ms = EXCLUDED.response_time_ms,
                        redirect_chain = EXCLUDED.redirect_chain,
                        error_message = EXCLUDED.error_message,
                        verified_at = NOW()
                    """,
                    ver_rows,
                    template="(" + ", ".join(["%s"] * 14) + ", NOW())",
                )

            conn.commit()
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            logger.exception("Failed saving website verifications")
            raise
        finally:
            release_connection(conn)
            conn = None

    if conn is not None:
        release_connection(conn)

    logger.info("Verified %d reachable websites out of %d candidates", len(verified_candidates), len(candidates))
    return verified_candidates


@activity.defn(name="run_website_crawl_and_enrichment")
async def run_website_crawl_and_enrichment_activity(
    verified_candidates: List[Dict[str, Any]],
    batch_id: str,
    max_pages: int = 6,
) -> Dict[str, Any]:
    """
    Crawls verified official websites, extracts contacts and C-suite leadership,
    discovers technology stack, and performs field cross-verification without overwriting.
    """
    _safe_heartbeat({"stage": "crawling_enrichment", "total": len(verified_candidates)})
    from packages.discovery.http import BOT_USER_AGENT

    async def allowed_page(url: str) -> bool:
        rules = await get_robots(url)
        return rules.can_fetch(url, BOT_USER_AGENT)

    crawler = SafeWebsiteCrawler(max_pages=max_pages, timeout=12.0, user_agent=BOT_USER_AGENT,
                                 allow_url=allowed_page)
    csuite_extractor = CSuiteExtractor()
    field_verifier = FieldCrossVerifier()
    taxonomy_classifier = ServiceTaxonomyClassifier()

    stats = {
        "domains_crawled": 0,
        "domains_failed": 0,
        "domains_robots_blocked": 0,
        "contacts_saved": 0,
        "executives_saved": 0,
        "services_saved": 0,
        "tech_stack_saved": 0,
        "cross_verifications_saved": 0,
    }

    field_cross_records = []
    tech_stack_records = []
    people_records = []
    contact_records = []
    services_records = []
    profile_updates = []

    for idx, c in enumerate(verified_candidates, 1):
        domain = c.get("domain")
        start_url = c.get("final_url") or c.get("website") or f"https://{domain}"
        place_id = c.get("place_id") or c.get("company_id")
        company_id = c.get("company_id")
        if not place_id:
            stats["domains_failed"] += 1
            continue

        _safe_heartbeat({"stage": "crawling", "domain": domain, "index": idx, "total": len(verified_candidates)})

        # Enforce robots.txt policy (RFC 9309, fail-closed on 5xx/unreachable) before crawling
        try:
            robots_checker = await get_robots(start_url)
            allowed = robots_checker.can_fetch(start_url)
            if not allowed:
                stats["domains_robots_blocked"] += 1
                logger.info("Skipping %s: disallowed by robots.txt policy", start_url)
                continue
        except Exception as robots_exc:
            stats["domains_robots_blocked"] += 1
            logger.warning("Skipping %s: robots.txt check failed closed (%s)", start_url, robots_exc)
            continue

        pages_raw = {}
        headers_collected: Dict[str, str] = {}
        try:
            crawl_res = await crawler.crawl(start_url)
            for u, p in crawl_res.items():
                html_content = p.html if hasattr(p, "html") else str(p)
                pages_raw[u] = html_content
                if hasattr(p, "headers") and p.headers:
                    headers_collected.update({str(k): str(v) for k, v in p.headers.items()})
        except Exception as exc:
            stats["domains_failed"] += 1
            logger.warning("Crawl failed for domain %s: %s", domain, exc)
            continue

        if not pages_raw:
            stats["domains_failed"] += 1
            continue
        stats["domains_crawled"] += 1

        # 1. Tech Stack Detection
        tech_list = TechStackDetector.detect(pages_raw, headers=headers_collected)
        for t in tech_list:
            tech_stack_records.append((
                domain, company_id, place_id, t["technology_name"], t["category"],
                t.get("version"), t.get("evidence_url"), t["confidence"], datetime.now(timezone.utc)
            ))

        # 2. C-Suite Leadership Extraction
        leaders = csuite_extractor.extract_leadership(pages_raw, place_id=place_id, company_id=company_id, run_id=batch_id)
        for lead in leaders:
            people_records.append((
                place_id, lead["full_name"], lead["role_title"], None, None,
                lead.get("source_url"), "website_csuite", "WEBSITE_INTELLIGENCE",
                lead.get("source_url"), batch_id, datetime.now(timezone.utc)
            ))

        # 3. Contact Channels (Regex from HTML)
        contacts = regex_contacts(pages_raw)
        for con in contacts:
            contact_records.append((
                place_id, con["contact_type"], con["value"], con.get("label"),
                con.get("extraction_method", "regex"), "WEBSITE_INTELLIGENCE",
                con.get("source_url"), batch_id, datetime.now(timezone.utc)
            ))

        # 4. Field Cross-Verification against evidence
        # Gather website evidence for name, phone, email, zip
        evidence = observed_field_evidence(contacts)
        f_results = field_verifier.verify_company_fields(domain, c, evidence)
        for fr in f_results:
            field_cross_records.append((
                domain, company_id, place_id, fr["field_name"], fr.get("original_value"),
                fr.get("website_value"), fr["status"], fr.get("evidence_url"),
                fr.get("evidence_snippet"), fr["confidence"], datetime.now(timezone.utc)
            ))

        # 5. Extract Company Overview, Services, and Office Locations via WebsiteExtractor
        try:
            page_objs = {
                u: PageResponse(url=u, status_code=200, html=h, headers={})
                for u, h in pages_raw.items()
            }
            extracted_profile = WebsiteExtractor.extract(
                {"primary_type": c.get("name"), "formatted_address": c.get("address")},
                page_objs,
            )
            prof = extracted_profile.get("profile") or {}

            overview = prof.get("overview")
            from packages.enrichment.industry_taxonomy import classify_industry_taxonomy
            from packages.enrichment.confidence import score_enriched_profile

            naics_res = classify_industry_taxonomy(
                llm_primary_industry=prof.get("industry"),
                stage1_category=c.get("category") or c.get("primary_category"),
                text_evidence=f"{overview or ''} {' '.join(prof.get('services') or [])}",
            )
            _conf_scores, _overall_conf = score_enriched_profile(
                {
                    "company_name": c.get("name"),
                    "taxonomy_code": naics_res.taxonomy_code,
                    "primary_industry": naics_res.primary_industry,
                    "summary": overview or "",
                    "tech_stack": [t[3] for t in tech_stack_records if t[0] == domain],
                    "business_contacts": contacts,
                    "leadership_cues": [p for p in people_records if p[0] == place_id],
                },
                website_verified=bool(c.get("is_reachable", True)),
                llm_used=False,
                crawled_pages_count=len(pages_raw),
            )
            stats["taxonomy_classified"] = stats.get("taxonomy_classified", 0) + (1 if naics_res.matched else 0)
            stats["last_overall_confidence"] = _overall_conf
            resolved_industry = naics_res.primary_industry if naics_res.matched else prof.get("industry")
            # Optional Pydantic-validated Ollama structured enrichment (no fabrication if unavailable)
            if overview and os.getenv("OLLAMA_ENABLED", "false").lower() == "true":
                try:
                    from pydantic import BaseModel as _BaseModel
                    from packages.infrastructure.ollama_client import OllamaClient

                    class _Stage2EnrichmentSchema(_BaseModel):
                        primary_industry: Optional[str] = None
                        summary: Optional[str] = None

                    llm_res = await OllamaClient().generate_structured(
                        prompt=f"Extract verified industry and 1-sentence summary strictly from:\n{overview[:1500]}",
                        response_model=_Stage2EnrichmentSchema,
                    )
                    if llm_res and llm_res.get("primary_industry") and not resolved_industry:
                        resolved_industry = str(llm_res["primary_industry"])
                        stats["ollama_enriched"] = stats.get("ollama_enriched", 0) + 1
                except Exception as llm_exc:
                    logger.debug("Ollama structured enrichment skipped for %s: %s", domain, llm_exc)
            if overview and company_id:
                profile_updates.append((company_id, overview, resolved_industry))

            for svc_name in (prof.get("services") or []):
                if not svc_name:
                    continue
                c_tax = taxonomy_classifier.classify_service(svc_name, group_hint="website")
                services_records.append((
                    place_id,
                    "website",
                    svc_name[:150],
                    c_tax.get("main_category"),
                    c_tax.get("subcategory"),
                    True,
                    None,
                    "website",
                    "WEBSITE_INTELLIGENCE",
                    start_url,
                    json.dumps(c_tax.get("tags") or []),
                    c_tax.get("taxonomy_version"),
                    batch_id,
                    datetime.now(timezone.utc),
                ))

            for loc_str in (prof.get("locations") or []):
                if loc_str and len(loc_str) > 5:
                    contact_records.append((
                        place_id, "address", loc_str[:255], "office_location",
                        "website_profile", "WEBSITE_INTELLIGENCE",
                        start_url, batch_id, datetime.now(timezone.utc)
                    ))
        except Exception as prof_exc:
            logger.debug("Profile extraction notice for %s: %s", domain, prof_exc)

    # Borrow a connection only for the short persistence transaction.
    conn = get_connection()
    if conn is None:
        raise DatabaseUnavailableError("Database unavailable for website enrichment")
    if conn:
        try:
            with conn.cursor() as cur:
                from psycopg2.extras import execute_values

                # Tech stack
                if tech_stack_records:
                    execute_values(
                        cur,
                        """
                        INSERT INTO staging_dataextraction.company_tech_stack (
                            domain, company_id, place_id, technology_name, category,
                            version, evidence_url, confidence, detected_at
                        ) VALUES %s
                        ON CONFLICT (domain, technology_name) DO UPDATE SET
                            version = COALESCE(EXCLUDED.version, staging_dataextraction.company_tech_stack.version),
                            confidence = GREATEST(EXCLUDED.confidence, staging_dataextraction.company_tech_stack.confidence),
                            detected_at = NOW()
                        """,
                        tech_stack_records,
                    )
                    stats["tech_stack_saved"] = len(tech_stack_records)

                # People / C-Suite
                if people_records:
                    execute_values(
                        cur,
                        """
                        INSERT INTO staging_dataextraction.place_people (
                            place_id, full_name, role_title, email, phone,
                            profile_url, extraction_method, source, source_url, run_id, scraped_at
                        ) VALUES %s
                        ON CONFLICT (place_id, full_name, role_title) DO NOTHING
                        """,
                        people_records,
                    )
                    stats["executives_saved"] = len(people_records)

                # Contacts
                if contact_records:
                    execute_values(
                        cur,
                        """
                        INSERT INTO staging_dataextraction.place_contacts (
                            place_id, contact_type, value, label,
                            extraction_method, source, source_url, run_id, scraped_at
                        ) VALUES %s
                        ON CONFLICT (place_id, contact_type, value) DO NOTHING
                        """,
                        contact_records,
                    )
                    stats["contacts_saved"] = len(contact_records)

                # Services from website
                if services_records:
                    execute_values(
                        cur,
                        """
                        INSERT INTO staging_dataextraction.place_services (
                            place_id, group_name, service_name, main_category, subcategory,
                            is_enabled, display_value, origin, source, source_url, tags,
                            taxonomy_version, run_id, scraped_at
                        ) VALUES %s
                        ON CONFLICT (place_id, group_name, service_name) DO UPDATE SET
                            main_category = COALESCE(EXCLUDED.main_category, staging_dataextraction.place_services.main_category),
                            subcategory = COALESCE(EXCLUDED.subcategory, staging_dataextraction.place_services.subcategory),
                            tags = EXCLUDED.tags,
                            scraped_at = NOW()
                        """,
                        services_records,
                    )
                    stats["services_saved"] = len(services_records)

                # Company profile overview
                for comp_id, over_text, ind_text in profile_updates:
                    cur.execute(
                        """
                        UPDATE staging_dataextraction.staging_companies
                        SET raw_payload = jsonb_set(
                            COALESCE(raw_payload, '{}'::jsonb),
                            '{website_profile}',
                            jsonb_build_object('overview', %s::text, 'industry', %s::text)
                        ), updated_at = NOW()
                        WHERE id = %s
                        """,
                        (over_text, ind_text, comp_id),
                    )

                # Field cross-verifications
                if field_cross_records:
                    execute_values(
                        cur,
                        """
                        INSERT INTO staging_dataextraction.field_cross_verifications (
                            domain, company_id, place_id, field_name, original_value,
                            website_value, status, evidence_url, evidence_snippet, confidence, checked_at
                        ) VALUES %s
                        ON CONFLICT (domain, field_name, original_value, website_value) DO UPDATE SET
                            status = EXCLUDED.status,
                            confidence = EXCLUDED.confidence,
                            checked_at = NOW()
                        """,
                        field_cross_records,
                    )
                    stats["cross_verifications_saved"] = len(field_cross_records)

            conn.commit()
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            logger.exception("Failed saving website intelligence records")
            raise
        finally:
            release_connection(conn)

    logger.info("Website intelligence enrichment complete: %s", stats)
    return stats


@activity.defn(name="run_stage2_multiquery_discovery")
async def run_stage2_multiquery_discovery_activity(
    run_id: str,
    organizations: List[Dict[str, Any]],
    max_queries_per_org: int = 15,
    hits_per_query: int = 6,
) -> Dict[str, Any]:
    """
    Temporal activity executing Stage 2 multi-query SearXNG discovery with
    PostgreSQL checkpointing (migration 033) and heartbeats.
    """
    from packages.enrichment.query_generator import DynamicSearXNGQueryGenerator
    from packages.enrichment.schemas import Stage2OrganizationInput
    from packages.enrichment.search_executor import (
        PostgresStage2SearchLedger,
        SearXNGMultiQueryExecutor,
    )
    from services.discovery.src.dataextraction_discovery.adapters.search.searxng_client import (
        SearXNGClient,
    )

    _safe_heartbeat({"stage": "multiquery_init", "run_id": run_id, "orgs": len(organizations)})
    generator = DynamicSearXNGQueryGenerator(max_queries_per_org=max_queries_per_org)
    client = SearXNGClient()
    if not client.configured:
        logger.warning("SEARXNG_BASE_URL is not configured; skipping multiquery discovery")
        return {"run_id": run_id, "organizations_processed": 0, "results_discovered": 0, "skipped": True}

    executor = SearXNGMultiQueryExecutor(client, hits_per_query=hits_per_query)
    conn = get_connection()
    if not conn:
        raise RuntimeError("Database connection unavailable for Stage 2 multiquery discovery")

    total_results = 0
    processed = 0
    try:
        ledger = PostgresStage2SearchLedger(conn)
        for idx, raw_org in enumerate(organizations):
            org = Stage2OrganizationInput.model_validate(raw_org)
            _safe_heartbeat({"stage": "multiquery_org", "index": idx, "org_id": str(org.organization_id)})
            queries = generator.generate_for_organization(org)
            outcome = await executor.execute_for_organization(
                ledger,
                organization_id=org.organization_id,
                raw_observation_id=org.raw_observation_id,
                run_id=run_id,
                queries=queries,
                verified_domain=org.verified_domain,
            )
            total_results += outcome.results_discovered
            processed += 1
    finally:
        release_connection(conn)

    return {
        "run_id": run_id,
        "organizations_processed": processed,
        "results_discovered": total_results,
        "skipped": False,
    }
