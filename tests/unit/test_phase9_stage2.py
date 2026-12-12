"""Phase 9 Stage 2 unit tests: discovery, SSRF/robots safety, HTML/Ollama extraction, versioning."""

from __future__ import annotations

import json
import uuid
from pathlib import Path
from typing import Iterator

import httpx
import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker

from packages.agents.stage_2_enrichment import (
    AICompanyExtractor,
    LLMCompanyExtractionPayload,
    SafeWebsiteCrawler,
    Stage2EnrichmentService,
    WebsiteDiscoveryService,
    classify_industry_taxonomy,
    extract_registered_domain,
)
from packages.core.config import PlatformSettings
from packages.core.exceptions import (
    BlockedAccessError,
    LLMIntegrationError,
    SSRFSecurityError,
)
from packages.database.base import Base
from packages.database.domains import ALL_DOMAINS
from packages.database.models import (
    EnrichedCompanyObservation,
    FieldProvenance,
    RawObservation,
    SourceDefinition,
    WebsiteCrawlEvidence,
)
from packages.integrations.llm import OllamaClient
from packages.integrations.searxng import SearXNGClient


@pytest.fixture()
def sqlite_session() -> Iterator[Session]:
    schema_map = {schema_name: None for schema_name in ALL_DOMAINS}
    engine = create_engine("sqlite:///:memory:").execution_options(
        schema_translate_map=schema_map
    )
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    session = factory()
    try:
        yield session
        session.commit()
    finally:
        session.close()
        engine.dispose()


def _dev_settings(**overrides: object) -> PlatformSettings:
    defaults: dict[str, object] = {
        "environment": "development",
        "ollama_enabled": True,
        "ollama_base_url": "http://localhost:11434",
        "ollama_model": "llama3.1:8b",
        "searxng_base_url": "http://localhost:8080",
        "_env_file": None,
    }
    defaults.update(overrides)
    return PlatformSettings(**defaults)  # type: ignore[arg-type]


_SAMPLE_HOME_HTML = """<!doctype html>
<html>
<head>
  <title>Lone Star Precision Manufacturing LLC</title>
  <meta name="description" content="ISO-9001 CNC precision manufacturing in Austin, Texas.">
  <script src="https://cdn.example.com/_next/static/app.js"></script>
  <script src="https://js.stripe.com/v3/"></script>
  <script type="application/ld+json">
    {"@type":"Organization","name":"Lone Star Precision Manufacturing LLC","founder":{"@type":"Person","name":"Elena Navarro","jobTitle":"CEO"}}
  </script>
</head>
<body>
  <header><a href="/about">About Us</a></header>
  <main>
    <p>Contact us at sales@lonestarprecision.example or +1 512-555-0141.</p>
    <a href="https://linkedin.com/company/lonestar-precision">LinkedIn</a>
  </main>
</body>
</html>"""

_SAMPLE_ABOUT_HTML = """<!doctype html>
<html>
<body>
  <h1>Leadership Team</h1>
  <div class="team-member">
    <h3>Carlos Mendez</h3>
    <p class="role">VP of Operations</p>
  </div>
</body>
</html>"""


async def test_website_discovery_searxng_filtering_and_redirect_ssrf() -> None:
    def searxng_handler(request: httpx.Request) -> httpx.Response:
        if "search" in str(request.url):
            return httpx.Response(
                200,
                json={
                    "results": [
                        {"url": "https://www.linkedin.com/company/lone-star", "title": "LinkedIn"},
                        {"url": "http://127.0.0.1:9000/internal", "title": "Localhost"},
                        {
                            "url": "https://lonestarprecision.example/about",
                            "title": "Lone Star Precision Manufacturing Official Site",
                            "content": "Austin CNC manufacturer",
                        },
                    ]
                },
            )
        return httpx.Response(404)

    def verify_handler(request: httpx.Request) -> httpx.Response:
        if "redirect-ssrf" in str(request.url):
            return httpx.Response(302, headers={"location": "http://169.254.169.254/latest/meta-data"})
        return httpx.Response(200)

    sx = SearXNGClient(_dev_settings(), http_transport=httpx.MockTransport(searxng_handler))
    discovery = WebsiteDiscoveryService(
        searxng_client=sx,
        http_transport=httpx.MockTransport(verify_handler),
    )

    candidate = await discovery.discover_for_observation(
        company_name="Lone Star Precision Manufacturing LLC",
        city="Austin",
        state_code="TX",
        raw_payload={"raw": {}, "extracted": {}},
        verify=True,
    )
    assert candidate is not None
    assert candidate.discovery_method == "searxng"
    assert candidate.domain == "lonestarprecision.example"
    assert candidate.verified is True
    assert extract_registered_domain("https://sub.pacificbaysoft.com/home") == "pacificbaysoft.com"

    with pytest.raises(SSRFSecurityError):
        await discovery.verify_website("https://redirect-ssrf.example.com/")


async def test_crawler_respects_robots_and_refuses_captcha_gates() -> None:
    def robots_disallow(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nDisallow: /\n")
        return httpx.Response(200, text="<html></html>")

    crawler_robots = SafeWebsiteCrawler(http_transport=httpx.MockTransport(robots_disallow))
    with pytest.raises(BlockedAccessError, match="robots.txt"):
        await crawler_robots.crawl_company_site("https://blockedbyrobots.example.com/")

    def captcha_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(404)
        return httpx.Response(200, text="<html><body><div class='cf-turnstile'>Verify you are human</div></body></html>")

    crawler_captcha = SafeWebsiteCrawler(http_transport=httpx.MockTransport(captcha_handler))
    with pytest.raises(BlockedAccessError, match="anti-bot/CAPTCHA"):
        await crawler_captcha.crawl_company_site("https://gated.example.com/")


async def test_ollama_structured_validation_and_malformed_fallback() -> None:
    llm_ok_transport = httpx.MockTransport(
        lambda _req: httpx.Response(
            200,
            json={
                "model": "llama3.1:8b",
                "done_reason": "stop",
                "message": {
                    "content": json.dumps(
                        {
                            "company_name": "Lone Star Precision Manufacturing LLC",
                            "summary": "Austin CNC precision manufacturing provider for aerospace and industrial OEMs.",
                            "primary_industry": "Industrial Manufacturing",
                            "sub_industries": ["CNC Machining", "Contract Manufacturing"],
                            "founded_year": 2012,
                            "employee_range": "51-200",
                            "headquarters_city": "Austin",
                            "headquarters_state": "TX",
                            "headquarters_country": "US",
                            "tech_stack_cues": ["ERPNet"],
                            "leadership_cues": [],
                            "business_contacts": [],
                        }
                    )
                },
            },
        )
    )
    ollama_ok = OllamaClient(_dev_settings(), http_transport=llm_ok_transport)
    parsed, meta = await ollama_ok.generate_structured(
        system_prompt="sys",
        user_prompt="user",
        response_model=LLMCompanyExtractionPayload,
    )
    assert parsed.founded_year == 2012
    assert meta["model"] == "llama3.1:8b"

    bad_llm = OllamaClient(
        _dev_settings(),
        http_transport=httpx.MockTransport(
            lambda _r: httpx.Response(200, json={"message": {"content": "not valid json"}})
        ),
    )
    with pytest.raises(LLMIntegrationError):
        await bad_llm.generate_structured(
            system_prompt="sys",
            user_prompt="user",
            response_model=LLMCompanyExtractionPayload,
        )

    # Taxonomy deterministic classification
    tax = classify_industry_taxonomy(sic_code="7372", stage1_category="Software")
    assert tax.taxonomy_code == "541511"
    assert tax.taxonomy_system == "NAICS-2022"


async def test_stage2_pipeline_end_to_end_preserves_evidence_and_versions(
    sqlite_session: Session,
    tmp_path: Path,
) -> None:
    src = SourceDefinition(
        source_key="google_maps_places",
        display_name="Google Maps",
        channel="google_maps",
        connector_class="example.GM",
        country_scope=["US"],
    )
    sqlite_session.add(src)
    sqlite_session.flush()

    obs = RawObservation(
        source_id=src.id,
        source_key="google_maps_places",
        source_channel="google_maps",
        run_id="run-s1-test",
        external_record_id="gmaps_us_tx_001",
        country_code="US",
        state_code="TX",
        payload_sha256="abc123",
        payload_json={
            "raw": {
                "business_name": "Lone Star Precision Manufacturing LLC",
                "website": "https://lonestarprecision.example",
            },
            "extracted": {
                "business_name": "Lone Star Precision Manufacturing LLC",
                "category": "manufacturing",
                "city": "Austin",
                "state": "TX",
                "country": "US",
                "website": "https://lonestarprecision.example",
            },
        },
    )
    sqlite_session.add(obs)
    sqlite_session.commit()

    def web_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nAllow: /\n")
        if request.url.path == "/about":
            return httpx.Response(
                200,
                text=_SAMPLE_ABOUT_HTML,
                headers={"content-type": "text/html"},
            )
        return httpx.Response(
            200,
            text=_SAMPLE_HOME_HTML,
            headers={"content-type": "text/html", "cf-ray": "abc123"},
        )

    mock_ollama = OllamaClient(
        _dev_settings(),
        http_transport=httpx.MockTransport(
            lambda _req: httpx.Response(
                200,
                json={
                    "model": "llama3.1:8b",
                    "message": {
                        "content": json.dumps(
                            {
                                "company_name": "Lone Star Precision Manufacturing LLC",
                                "summary": "Precision CNC machinery and industrial components manufacturer in Austin, TX.",
                                "primary_industry": "Industrial Manufacturing",
                                "sub_industries": ["CNC Manufacturing"],
                                "founded_year": 2015,
                                "employee_range": "50-100",
                                "headquarters_city": "Austin",
                                "headquarters_state": "TX",
                                "headquarters_country": "US",
                                "tech_stack_cues": [],
                                "leadership_cues": [],
                                "business_contacts": [],
                            }
                        )
                    },
                },
            )
        ),
    )

    transport = httpx.MockTransport(web_handler)
    service_v2 = Stage2EnrichmentService(
        settings=_dev_settings(),
        discovery=WebsiteDiscoveryService(http_transport=transport),
        crawler=SafeWebsiteCrawler(http_transport=transport),
        extractor=AICompanyExtractor(ollama_client=mock_ollama),
        staging_root=tmp_path,
        extraction_version="2.0.0",
    )

    res_v2 = await service_v2.enrich_observation(
        sqlite_session,
        obs,
        run_id=f"s2-{uuid.uuid4().hex[:6]}",
        verify_website=True,
    )
    assert res_v2.website_verified is True
    assert res_v2.canonical_domain == "lonestarprecision.example"
    assert res_v2.llm_used is True
    assert res_v2.profile.taxonomy_code == "332710"
    assert {"Next.js", "Stripe", "Cloudflare"}.issubset(set(res_v2.profile.tech_stack))
    assert any(c.value == "sales@lonestarprecision.example" for c in res_v2.profile.business_contacts)
    assert any(leader.name == "Elena Navarro" for leader in res_v2.profile.leadership_cues)
    assert any(leader.name == "Carlos Mendez" for leader in res_v2.profile.leadership_cues)
    assert res_v2.profile.overall_confidence > 0.75

    # Re-enrich same observation under version 2.1.0 -> preserves both versions cleanly
    service_v21 = Stage2EnrichmentService(
        settings=_dev_settings(),
        discovery=WebsiteDiscoveryService(http_transport=transport),
        crawler=SafeWebsiteCrawler(http_transport=transport),
        extractor=AICompanyExtractor(ollama_client=None),
        staging_root=tmp_path,
        extraction_version="2.1.0",
    )
    await service_v21.enrich_observation(
        sqlite_session,
        obs,
        run_id=f"s2-v21-{uuid.uuid4().hex[:6]}",
        verify_website=True,
    )

    versions = sqlite_session.scalars(
        select(EnrichedCompanyObservation).where(EnrichedCompanyObservation.observation_id == obs.id)
    ).all()
    assert {v.extraction_version for v in versions} == {"2.0.0", "2.1.0"}

    evidences = sqlite_session.scalars(
        select(WebsiteCrawlEvidence).where(WebsiteCrawlEvidence.observation_id == obs.id)
    ).all()
    assert len(evidences) == 2

    provenance_rows = sqlite_session.scalars(
        select(FieldProvenance).where(FieldProvenance.observation_id == obs.id)
    ).all()
    assert len(provenance_rows) >= 6
    assert (tmp_path / "enrichment").exists()
