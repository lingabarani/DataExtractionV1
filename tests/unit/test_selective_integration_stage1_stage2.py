"""Regression & integration tests for selective Roshan -> Primary Stage 1 & Stage 2 integration."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import httpx
import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_stage1_gmaps_rotation_pools_removed_and_default_halt() -> None:
    from packages.scrapers.google_maps.src.gmaps_scraper import http as gmaps_http
    from packages.scrapers.google_maps.src.gmaps_scraper.config import ScraperConfig

    assert ScraperConfig().rotate_identity_on_block is False
    assert gmaps_http._UA_POOL == []
    assert gmaps_http._LANG_POOL == []
    assert gmaps_http._SOCS_POOL == []


def test_stage1_gmaps_strict_search_rpc_block_malformed_and_redirect() -> None:
    from packages.scrapers.google_maps.src.gmaps_scraper.search import (
        BlockedAccessError,
        GoogleMapsParseError,
        parse_search_rpc_strict,
        unwrap_google_redirect_url,
    )

    assert (
        unwrap_google_redirect_url("https://www.google.com/url?q=https://example.com/about&sa=U")
        == "https://example.com/about"
    )
    with pytest.raises(BlockedAccessError):
        parse_search_rpc_strict("We detected unusual traffic from your computer network")
    with pytest.raises(GoogleMapsParseError):
        parse_search_rpc_strict(")]}'\n{not-json")
    stubs, status = parse_search_rpc_strict(")]}'\n[[null, [null]]]")
    assert stubs == []
    assert status == "confirmed_end"


def test_stage1_temporal_gmaps_retry_marks_non_retryable_errors() -> None:
    src = (
        REPO_ROOT / "packages" / "temporal" / "workflows" / "gmaps_extraction_workflow.py"
    ).read_text(encoding="utf-8")
    assert "non_retryable_error_types" in src
    assert '"BlockedAccessError"' in src
    assert '"SSRFSecurityError"' in src


def test_stage2_page_response_accepts_headers_kwarg() -> None:
    from packages.scrapers.google_maps.src.gmaps_scraper.website.crawler import PageResponse

    p = PageResponse(url="https://example.com", status_code=200, html="<p>hi</p>", headers={"X-Test": "1"})
    assert p.headers == {"X-Test": "1"}


def test_stage2_contact_extractor_reads_actual_keys() -> None:
    from packages.scrapers.google_maps.src.gmaps_scraper.website.extractor import ContactExtractor

    html = '<html><body><a href="mailto:sales@acme.com">Email</a><p>Jane Doe, Chief Executive Officer</p></body></html>'
    res = ContactExtractor.extract_from_html(html, base_url="https://acme.com")
    assert "sales@acme.com" in res["emails"]


def test_stage2_deep_intelligence_no_random_review_fallback_and_ssrf_guard() -> None:
    src = (REPO_ROOT / "packages" / "enrichment" / "website" / "deep_intelligence.py").read_text(encoding="utf-8")
    assert "is_safe_url(" in src
    assert "urllib.request.urlopen" not in src
    assert "query top recent verified reviews across master" not in src


def test_stage2_website_discoverer_disables_blind_redirects_and_checks_ssrf() -> None:
    src = (
        REPO_ROOT / "packages" / "scrapers" / "google_maps" / "src" / "gmaps_scraper" / "website" / "discovery.py"
    ).read_text(encoding="utf-8")
    assert "follow_redirects=False" in src
    assert "is_safe_url(" in src


def test_stage2_searxng_client_filters_ssrf_urls() -> None:
    from services.discovery.src.dataextraction_discovery.adapters.search.searxng_client import (
        SearXNGClient,
        SearXNGError,
    )

    unconfigured = SearXNGClient(base_url="")
    with pytest.raises(SearXNGError, match="SEARXNG_BASE_URL"):
        asyncio.run(unconfigured.search("acme corp"))

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "results": [
                    {"url": "http://127.0.0.1/admin", "title": "Internal", "engines": ["local"]},
                    {"url": "https://example.com", "title": "Example Corp", "content": "Official site", "engines": ["duckduckgo"]},
                ]
            },
        )

    client = SearXNGClient(
        base_url="http://searxng.local:8080",
        http_transport=httpx.MockTransport(handler),
    )
    hits = asyncio.run(client.search("Example Corp", check_dns=False))
    assert len(hits) == 1
    assert hits[0].url == "https://example.com"


def test_stage2_naics_taxonomy_no_silent_541990_fallback() -> None:
    from packages.enrichment.industry_taxonomy import classify_industry_taxonomy

    unmatched = classify_industry_taxonomy(text_evidence="completely unrelated mystery text")
    assert unmatched.matched is False
    assert unmatched.taxonomy_code is None
    assert unmatched.primary_industry is None

    matched = classify_industry_taxonomy(text_evidence="enterprise SaaS cloud analytics platform")
    assert matched.matched is True
    assert matched.taxonomy_code == "541511"


def test_stage2_confidence_scoring_honest_when_unclassified() -> None:
    from packages.enrichment.confidence import score_enriched_profile

    scores, overall = score_enriched_profile(
        {"company_name": "Acme", "taxonomy_code": None, "summary": ""},
        website_verified=False,
        llm_used=False,
        crawled_pages_count=0,
    )
    assert scores["industry_taxonomy"] == 0.0
    assert 0.0 <= overall <= 1.0


def test_stage1_orchestrator_uses_strict_search_rpc() -> None:
    src = (
        REPO_ROOT / "packages" / "scrapers" / "google_maps" / "src" / "gmaps_scraper" / "orchestrator.py"
    ).read_text(encoding="utf-8")
    assert "parse_search_rpc_strict(" in src
    assert "except BlockedAccessError" in src
    assert "except GoogleMapsParseError" in src


def test_stage1_ncua_source_tag_not_hardcoded_fdic() -> None:
    src = (REPO_ROOT / "packages" / "scrapers" / "federal" / "fetch_fdic.py").read_text(encoding="utf-8")
    assert '_upsert(cur, lead, source="NCUA")' in src
    assert 'resolved_source = source or record.get("api_source") or "FDIC"' in src


def test_stage2_agent8_enforces_robots_txt_before_crawl() -> None:
    src = (
        REPO_ROOT / "packages" / "temporal" / "activities" / "website_intelligence_activities.py"
    ).read_text(encoding="utf-8")
    assert "robots_checker = get_robots()" in src
    assert "await robots_checker.allowed(start_url)" in src
    assert "domains_robots_blocked" in src


def test_stage2_ollama_client_supports_pydantic_json_schema() -> None:
    from pydantic import BaseModel
    from packages.infrastructure.ollama_client import OllamaClient

    class CompanySummary(BaseModel):
        company_name: str
        industry: str

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        # Verify native JSON Schema passed via Ollama `format`
        assert isinstance(body["format"], dict)
        assert "properties" in body["format"]
        return httpx.Response(
            200,
            json={"response": json.dumps({"company_name": "Acme Corp", "industry": "SaaS"})},
        )

    client = OllamaClient(config={"base_url": "http://localhost:11434", "enabled": True})
    client._client = httpx.AsyncClient(
        base_url="http://localhost:11434",
        transport=httpx.MockTransport(handler),
    )
    out = asyncio.run(client.generate_structured("summarize", response_model=CompanySummary))
    assert out == {"company_name": "Acme Corp", "industry": "SaaS"}

