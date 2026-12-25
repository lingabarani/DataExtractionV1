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
    assert "robots_checker = await get_robots(start_url)" in src
    assert "robots_checker.can_fetch(start_url)" in src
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


def test_stage1_openfda_and_usgs_fixes() -> None:
    openfda_src = (
        REPO_ROOT / "packages" / "scrapers" / "us_enrichment" / "connectors" / "openfda_client.py"
    ).read_text(encoding="utf-8")
    usgs_src = (
        REPO_ROOT / "packages" / "scrapers" / "us_enrichment" / "connectors" / "usgs_client.py"
    ).read_text(encoding="utf-8")
    assert 'registration.state_code:"' in openfda_src
    assert 'establishment_type:"{state}"' not in openfda_src
    assert 'site_props.get("cityName")' in usgs_src


def test_stage1_gmaps_raw_store_writes_sha256_jsonl_and_blocks_traversal(tmp_path: Path) -> None:
    from packages.scrapers.google_maps.src.gmaps_scraper.raw_store import GoogleMapsRawStore

    store = GoogleMapsRawStore(base_dir=tmp_path)
    path_str, digest = store.persist_raw_payload(
        run_id="../escape-attempt",
        section="search/pages",
        external_id="tile-1",
        payload={"places": []},
    )
    target = Path(path_str)
    assert target.exists()
    assert target.resolve().is_relative_to(store.root.resolve())
    assert len(digest) == 64
    envelope = json.loads(target.read_text(encoding="utf-8").strip())
    assert envelope["payload_sha256"] == digest


def test_stage2_query_generator_and_website_discoverer_searxng() -> None:
    from services.discovery.src.dataextraction_discovery.adapters.search.query_generator import (
        generate_discovery_queries,
    )
    from services.discovery.src.dataextraction_discovery.adapters.search.searxng_client import (
        SearXNGClient,
    )
    from packages.scrapers.google_maps.src.gmaps_scraper.website.discovery import WebsiteDiscoverer

    queries = generate_discovery_queries(
        {"name": "Acme Robotics", "city": "Austin", "state_code": "TX", "category": "Manufacturing", "country_code": "US"}
    )
    assert len(queries) >= 2
    assert "Acme Robotics" in queries[0]

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"results": [{"url": "https://acmerobotics.com", "title": "Acme Robotics", "engines": ["bing"]}]},
        )

    sx = SearXNGClient(base_url="http://searxng.local:8080", http_transport=httpx.MockTransport(handler))
    discoverer = WebsiteDiscoverer(searxng_client=sx)
    from unittest.mock import patch
    with patch("packages.integrations.searxng.is_safe_url", return_value=(True, "")):
        url, method = asyncio.run(discoverer.discover_candidate({"name": "Acme Robotics", "city": "Austin", "state_code": "TX"}))
    assert url == "https://acmerobotics.com"
    assert method == "searxng"


def test_stage2_searxng_settings_hardened() -> None:
    cfg_text = (REPO_ROOT / "infra" / "searxng" / "settings.yml").read_text(encoding="utf-8")
    assert "limiter: true" in cfg_text
    assert "dex-local-searxng-dev-secret-key" not in cfg_text
    assert "secret_key:" not in cfg_text


def test_runtime_call_graph_wiring_verified() -> None:
    orch_src = (
        REPO_ROOT / "packages" / "scrapers" / "google_maps" / "src" / "gmaps_scraper" / "orchestrator.py"
    ).read_text(encoding="utf-8")
    assert "GoogleMapsRawStore(" in orch_src
    assert "raw_store.persist_raw_payload(" in orch_src
    assert "gmaps_p0_ledger.reserve_business_idempotent(" in orch_src
    # Confirm raw capture happens BEFORE strict RPC parsing
    assert orch_src.index("raw_store.persist_raw_payload(") < orch_src.index("parse_search_rpc_strict(")

    w8_src = (
        REPO_ROOT / "packages" / "temporal" / "activities" / "website_intelligence_activities.py"
    ).read_text(encoding="utf-8")
    assert "classify_industry_taxonomy(" in w8_src
    assert "score_enriched_profile(" in w8_src
    assert "taxonomy_classified" in w8_src

    compose_src = (REPO_ROOT / "infra" / "docker-compose.yml").read_text(encoding="utf-8")
    assert "dex-searxng" in compose_src
    assert "SEARXNG_SECRET" in compose_src
    assert "SEARXNG_BASE_URL" in compose_src
    assert "minio:" in compose_src
    assert "ollama:" in compose_src


def test_wp1_opendata_worker_opendirs_and_federal_writer() -> None:
    worker_src = (
        REPO_ROOT / "packages" / "temporal" / "workers" / "worker_registry.py"
    ).read_text(encoding="utf-8")
    assert "OpenDataIngestionWorkflow" in worker_src
    assert "run_openfda_extraction_activity" in worker_src

    writer_src = (
        REPO_ROOT / "packages" / "scrapers" / "us_enrichment" / "storage" / "federal_postgres_writer.py"
    ).read_text(encoding="utf-8")
    assert "INSERT INTO businesses" not in writer_src
    assert "INSERT INTO people" not in writer_src
    assert "upsert_staging_record(" in writer_src

    od_src = (
        REPO_ROOT / "packages" / "scrapers" / "us_enrichment" / "connectors" / "opendirectories_client.py"
    ).read_text(encoding="utf-8")
    assert "oclajxwxyxorlfhahoqj.supabase.co" not in od_src
    assert "OPENDIRECTORIES_BASE_URL" in od_src
    assert "is_safe_url(" in od_src
    assert '"directory"' in od_src


def test_wp1_03_polygon_clipping_and_tile_coverage() -> None:
    from packages.scrapers.google_maps.src.gmaps_scraper.geo.boundaries import (
        get_region_bounding_boxes,
        point_in_region_boundary,
        validate_tile_coverage,
    )

    # Austin, TX is inside TX polygon; Pacific Ocean far west of CA is outside
    assert point_in_region_boundary("US", "TX", 30.2672, -97.7431) is True
    assert point_in_region_boundary("US", "CA", 34.0, -124.0) is False
    # Tijuana / Baja California Norte polygon check
    assert point_in_region_boundary("MX", "BCN", 31.8, -115.5) is True

    tx_box = get_region_bounding_boxes("US", "TX")[0]
    full_tile = [{"min_lat": tx_box.min_lat, "max_lat": tx_box.max_lat, "min_lng": tx_box.min_lng, "max_lng": tx_box.max_lng}]
    res = validate_tile_coverage("US", "TX", full_tile)
    assert res["sampled"] > 0
    assert res["complete"] is True
    assert res["coverage_ratio"] == 1.0


def test_wp1_04_sec_full_form_types_and_honest_unavailable_fields() -> None:
    src = (REPO_ROOT / "packages" / "scrapers" / "federal" / "fetch_sec_edgar.py").read_text(encoding="utf-8")
    assert "def _fetch_submission_contact(cik: str, form_types: str | None = None)" in src
    assert "unavailable_fields" in src
    assert "matched_forms" in src
    assert "data.get(\"officers\"" not in src


def test_wp2_01_header_status_matches_admin_portal_contract() -> None:
    src = (REPO_ROOT / "packages" / "api" / "routers" / "orchestration_router.py").read_text(encoding="utf-8")
    for key in ('"platform":', '"temporal":', '"database":', '"opensearch":', '"onereach":', '"telemetry":'):
        assert key in src
    panel_src = (
        REPO_ROOT / "apps" / "admin-portal" / "src" / "components" / "pipeline" / "pipeline-panel.tsx"
    ).read_text(encoding="utf-8")
    assert 'status: "OFFLINE"' in panel_src
    assert 'connected: false' in panel_src






