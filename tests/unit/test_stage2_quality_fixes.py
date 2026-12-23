"""Regression tests for Stage 2 post-integration quality fixes (Issues 1-4)."""

from __future__ import annotations

from pathlib import Path

import httpx
import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker

from packages.agents.stage_1_discovery.bootstrap import sync_builtin_stage1_sources
from packages.agents.stage_1_discovery.google_maps.connector import GOOGLE_MAPS_SOURCE_KEY
from packages.agents.stage_2_enrichment import (
    AICompanyExtractor,
    SafeWebsiteCrawler,
    Stage2EnrichmentService,
    WebsiteDiscoveryService,
    classify_industry_taxonomy,
)
from packages.agents.stage_2_enrichment.schemas import Stage2OrganizationInput
from packages.agents.stage_2_enrichment.search_executor import classify_search_result
from packages.core.config import PlatformSettings
from packages.database.base import Base
from packages.database.domains import ALL_DOMAINS
from packages.database.models import (
    EnrichedCompanyObservation,
    GoogleMapsDiscoveredBusiness,
    GoogleMapsGeoTile,
    GoogleMapsScrapeTask,
    RawObservation,
    SourceDefinition,
)
from packages.integrations.searxng import SearXNGClient


@pytest.fixture()
def sqlite_session() -> Session:
    schema_map = {schema_name: None for schema_name in ALL_DOMAINS}
    engine = create_engine("sqlite:///:memory:").execution_options(schema_translate_map=schema_map)
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    session = factory()
    try:
        yield session
        session.commit()
    finally:
        session.close()
        engine.dispose()


def _dev_settings() -> PlatformSettings:
    return PlatformSettings(
        environment="development",
        ollama_enabled=False,
        searxng_base_url="http://localhost:8080",
        _env_file=None,
    )


def test_search_result_classification_distinguishes_social_and_directory() -> None:
    assert (
        classify_search_result(
            "https://www.tiktok.com/@lurase",
            domain="tiktok.com",
            query_category="company_profile",
        )
        == "social_profile"
    )
    assert (
        classify_search_result(
            "https://www.seccionamarilla.com.mx/resultados/enfermeras",
            domain="seccionamarilla.com.mx",
            query_category="company_profile",
        )
        == "directory"
    )
    assert (
        classify_search_result(
            "https://www.siem.gob.mx/empresa/123",
            domain="siem.gob.mx",
            query_category="registration",
        )
        == "registry_directory"
    )


def test_taxonomy_stage1_priority_and_conflict_detection() -> None:
    # Unverified third-party text mentioning software/analytics must NOT override Stage 1 healthcare
    res = classify_industry_taxonomy(
        llm_primary_industry=None,
        stage1_category="Home health care service",
        text_evidence="TikTok analytics platform software cloud",
        website_verified=False,
    )
    assert res.taxonomy_code == "621610"
    assert res.industry_conflict is False

    # Conflicting verified LLM output flags conflict while preserving Stage 1 NAICS
    conflict_res = classify_industry_taxonomy(
        llm_primary_industry="Enterprise Software & SaaS",
        stage1_category="Home health care service",
        text_evidence="Cloud software analytics",
        website_verified=True,
    )
    assert conflict_res.taxonomy_code == "621610"
    assert conflict_res.industry_conflict is True
    assert conflict_res.industry_conflict_reason is not None


async def test_third_party_only_org_does_not_promote_social_or_directory_or_tech(
    sqlite_session: Session,
    tmp_path: Path,
) -> None:
    sync_builtin_stage1_sources(sqlite_session, approved_policy=True)
    src = sqlite_session.scalar(
        select(SourceDefinition).where(SourceDefinition.source_key == GOOGLE_MAPS_SOURCE_KEY)
    )
    assert src is not None

    obs = RawObservation(
        source_id=src.id,
        source_key=GOOGLE_MAPS_SOURCE_KEY,
        source_channel="google_maps",
        run_id="r-qual-1",
        external_record_id="gmap-nur-1",
        country_code="MX",
        state_code="AGU",
        payload_sha256="sha-qual-1",
        payload_json={
            "raw": {"business_name": "Lurase Enfermería a Domicilio en Aguascalientes"},
            "extracted": {
                "business_name": "Lurase Enfermería a Domicilio en Aguascalientes",
                "category": "Home health care service",
                "city": "Aguascalientes",
                "state": "AGU",
                "country": "MX",
            },
        },
    )
    sqlite_session.add(obs)
    sqlite_session.flush()

    tile = GoogleMapsGeoTile(
        tile_id="MX-AGU-R0",
        country_code="MX",
        state_code="AGU",
        state_name="Aguascalientes",
        row_idx=0,
        col_idx=0,
        min_lat=21.6,
        max_lat=22.4,
        min_lon=-102.9,
        max_lon=-101.8,
        center_lat=22.0,
        center_lon=-102.35,
        radius_km=40.0,
        overlap_km=5.0,
        boundary_method="polygon_grid",
    )
    sqlite_session.add(tile)
    sqlite_session.flush()

    task = GoogleMapsScrapeTask(
        run_id="r-qual-1",
        task_key="MX:AGU:CAT_HEALTH:SUB001:t0",
        source_id=src.id,
        geo_tile_uuid=tile.id,
        country_code="MX",
        state_code="AGU",
        state_name="Aguascalientes",
        category_id="CAT_HEALTH",
        category_name="Healthcare",
        subcategory_id="SUB001",
        subcategory_name="Home health care service",
        tile_id=tile.tile_id,
        search_query="home health care",
        search_language="es",
        status="completed",
    )
    sqlite_session.add(task)
    sqlite_session.flush()

    biz = GoogleMapsDiscoveredBusiness(
        raw_observation_id=obs.id,
        task_id=task.id,
        source_id=src.id,
        run_id="r-qual-1",
        country_code="MX",
        state_code="AGU",
        state_name="Aguascalientes",
        category_id="CAT_HEALTH",
        category_name="Healthcare",
        subcategory_id="SUB001",
        subcategory_name="Home health care service",
        tile_id=tile.tile_id,
        place_id="place-nur-1",
        business_name="Lurase Enfermería a Domicilio en Aguascalientes",
        primary_category="Home health care service",
        city="Aguascalientes",
        website=None,
    )
    sqlite_session.add(biz)
    sqlite_session.flush()

    def sx_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "url": "https://www.tiktok.com/about",
                        "title": "TikTok About",
                        "content": "TikTok platform analytics",
                    },
                    {
                        "url": "https://www.seccionamarilla.com.mx/resultados/lurase",
                        "title": "Lurase en Sección Amarilla",
                        "content": "Enfermería a domicilio en Aguascalientes",
                    },
                ]
            },
        )

    service = Stage2EnrichmentService(
        settings=_dev_settings(),
        discovery=WebsiteDiscoveryService(
            searxng_client=SearXNGClient(_dev_settings(), http_transport=httpx.MockTransport(sx_handler))
        ),
        crawler=SafeWebsiteCrawler(),
        extractor=AICompanyExtractor(ollama_client=None),
        staging_root=tmp_path,
    )

    org_in = Stage2OrganizationInput(
        organization_id=biz.id,
        raw_observation_id=obs.id,
        company_name=biz.business_name,
        country="MX",
        state="AGU",
        city="Aguascalientes",
        business_category="Home health care service",
    )
    result = await service.enrich_organization(
        sqlite_session,
        org_in,
        run_id="r-qual-1",
        max_queries_per_org=3,
        verify_website=True,
    )

    assert result.website_verified is False
    assert result.canonical_domain is None
    assert result.website_url is None
    assert result.profile.taxonomy_code == "621610"
    assert result.profile.tech_stack == []
    assert result.profile.field_extraction_methods["tech_stack"] == "unverified_skipped"
    assert len(result.profile.third_party_urls) >= 2

    row = sqlite_session.scalar(
        select(EnrichedCompanyObservation).where(EnrichedCompanyObservation.organization_id == biz.id)
    )
    assert row is not None
    assert row.canonical_domain is None
    assert row.website_verified is False


async def test_certification_distinguishes_general_mention_vs_unverified_claim(
    sqlite_session: Session,
    tmp_path: Path,
) -> None:
    sync_builtin_stage1_sources(sqlite_session, approved_policy=True)
    src = sqlite_session.scalar(
        select(SourceDefinition).where(SourceDefinition.source_key == GOOGLE_MAPS_SOURCE_KEY)
    )
    assert src is not None

    obs = RawObservation(
        source_id=src.id,
        source_key=GOOGLE_MAPS_SOURCE_KEY,
        source_channel="google_maps",
        run_id="r-qual-2",
        external_record_id="gmap-cert-1",
        country_code="MX",
        state_code="AGU",
        payload_sha256="sha-qual-2",
        payload_json={
            "raw": {"business_name": "Clinica Vida Saludable"},
            "extracted": {
                "business_name": "Clinica Vida Saludable",
                "category": "Medical clinic",
                "website": "https://clinicavidasaludable.example",
                "country": "MX",
            },
        },
    )
    sqlite_session.add(obs)
    sqlite_session.flush()

    html = """<!doctype html><html><head><title>Clinica Vida Saludable</title></head>
    <body>
      <h1>Clinica Vida Saludable</h1>
      <p>Registro sanitario COFEPRIS folio 2024-8891 autorizado.</p>
      <p>Leemos noticias sobre HIPAA en congresos internacionales.</p>
    </body></html>"""

    mock_web = httpx.MockTransport(
        lambda req: (
            httpx.Response(200, text="User-agent: *\nAllow: /\n")
            if req.url.path == "/robots.txt"
            else httpx.Response(200, text=html, headers={"content-type": "text/html"})
        )
    )

    service = Stage2EnrichmentService(
        settings=_dev_settings(),
        discovery=WebsiteDiscoveryService(http_transport=mock_web),
        crawler=SafeWebsiteCrawler(http_transport=mock_web),
        extractor=AICompanyExtractor(ollama_client=None),
        staging_root=tmp_path,
    )
    res = await service.enrich_observation(sqlite_session, obs, run_id="r-qual-2", verify_website=True)

    assert res.website_verified is True
    assert res.profile.taxonomy_code == "621111"
    # COFEPRIS has explicit regulatory registration phrasing -> unverified_claim (not verified)
    # HIPAA is only a general mention -> general_mention, not promoted to certifications
    assert "COFEPRIS" in res.profile.certifications
    assert "HIPAA" not in res.profile.certifications
    claims_by_name = {c.name: c for c in res.profile.certification_claims}
    assert claims_by_name["COFEPRIS"].claim_type == "regulatory_registration"
    assert claims_by_name["COFEPRIS"].verification_status == "claimed"
    assert claims_by_name["COFEPRIS"].verified is False
    assert claims_by_name["COFEPRIS"].source_url is not None
    assert claims_by_name["HIPAA"].claim_type == "general_mention"
    assert claims_by_name["HIPAA"].verification_status == "unverified"
