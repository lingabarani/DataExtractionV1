"""Task 5A regression tests: NAICS false positives, Spanish taxonomy, cert dedupe, HTML products/services."""

from __future__ import annotations

from bs4 import BeautifulSoup

from packages.agents.stage_2_enrichment.ai_extractor import AICompanyExtractor
from packages.agents.stage_2_enrichment.certification_verifier import extract_certification_claims
from packages.agents.stage_2_enrichment.html_extractor import (
    extract_products_and_services_from_html,
)
from packages.agents.stage_2_enrichment.schemas import CrawledPageArtifact
from packages.agents.stage_2_enrichment.taxonomy import classify_industry_taxonomy


def _page(url: str, text: str, title: str = "Home") -> CrawledPageArtifact:
    return CrawledPageArtifact(
        url=url,
        final_url=url,
        domain="example.com",
        http_status=200,
        html=f"<html><head><title>{title}</title></head><body>{text}</body></html>",
        text_content=text,
        title=title,
        content_sha256="sha-5a",
    )


def test_viessmann_customer_vertical_hotel_does_not_classify_as_hotel() -> None:
    res = classify_industry_taxonomy(
        stage1_category="Manufacturer",
        primary_text_evidence="Viessmann Manufacturing Co | Commercial Heating & Boilers",
        text_evidence="Our boiler systems serve homes, a hotel, and commercial buildings.",
        website_verified=True,
    )
    assert res.stage1_category == "Manufacturer"
    assert res.taxonomy_code is None
    assert res.classification_status == "provisional"
    assert res.industry_conflict is False


def test_hotel_with_onsite_restaurant_does_not_flag_conflict() -> None:
    res = classify_industry_taxonomy(
        stage1_category="Hotel",
        primary_text_evidence="Hotel Francia Aguascalientes | Restaurante y Hospedaje",
        text_evidence="Disfruta nuestro restaurante tradicional y habitaciones boutique.",
        website_verified=True,
    )
    assert res.taxonomy_code == "721110"
    assert res.industry_conflict is False
    assert res.classification_status == "verified"


def test_spanish_biotechnology_and_consulting_categories() -> None:
    bio = classify_industry_taxonomy(
        stage1_category="Empresa de biotecnología", website_verified=False
    )
    assert bio.taxonomy_code == "541714"

    cons = classify_industry_taxonomy(
        stage1_category="Consultora de administración", website_verified=False
    )
    assert cons.taxonomy_code == "541611"


def test_certification_deduplication_across_subpages_and_distinct_certs() -> None:
    p_home = _page("https://fieldingmfg.com/", "Fielding Manufacturing is ISO 9001 certified.")
    p_about = _page("https://fieldingmfg.com/about", "We maintain ISO 9001 certification.")
    claims = extract_certification_claims(
        [p_home, p_about],
        [],
        company_name="Fielding Manufacturing",
        website_verified=True,
    )
    assert len(claims) == 1
    assert claims[0].name == "ISO 9001"
    assert claims[0].supporting_urls == [
        "https://fieldingmfg.com/",
        "https://fieldingmfg.com/about",
    ]

    # Distinct certificate numbers must NOT be merged
    p_a = _page("https://acme.example/a", "ISO 9001 certified, Certificate No. FM-111.")
    p_b = _page("https://acme.example/b", "ISO 9001 certified, Certificate No. FM-222.")
    distinct = extract_certification_claims(
        [p_a, p_b], [], company_name="Acme", website_verified=True
    )
    assert len(distinct) == 2
    assert {c.certificate_number for c in distinct} == {"FM-111", "FM-222"}


async def test_deterministic_html_products_and_services_extraction() -> None:
    html = """
    <html><body>
      <h2>Our Products</h2>
      <ul><li>Titanium Manifolds</li><li>Aluminum Housings</li></ul>
      <h2>Services</h2>
      <ul><li>5-Axis CNC Machining</li><li>CMM Inspection</li></ul>
    </body></html>
    """
    soup = BeautifulSoup(html, "lxml")
    prods, servs = extract_products_and_services_from_html(soup, visible_text="")
    assert prods == ["Titanium Manifolds", "Aluminum Housings"]
    assert servs == ["5-Axis CNC Machining", "CMM Inspection"]

    ext = AICompanyExtractor(ollama_client=None)
    page = CrawledPageArtifact(
        url="https://acmecnc.example/",
        final_url="https://acmecnc.example/",
        domain="acmecnc.example",
        http_status=200,
        html=html,
        text_content="Acme CNC",
        title="Acme CNC",
        content_sha256="sha-prod",
    )
    prof, llm_used, _, _ = await ext.extract_profile(
        raw_payload={"extracted": {"business_name": "Acme CNC", "category": "Machine shop"}},
        pages=[page],
        website_verified=True,
    )
    assert llm_used is False
    assert prof.products == ["Titanium Manifolds", "Aluminum Housings"]
    assert prof.services == ["5-Axis CNC Machining", "CMM Inspection"]
