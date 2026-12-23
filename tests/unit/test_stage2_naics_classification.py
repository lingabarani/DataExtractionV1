"""Task 2 tests: NAICS-2022 taxonomy audit, classification quality, and no-541990 fallback."""

from __future__ import annotations

from packages.agents.stage_2_enrichment.ai_extractor import AICompanyExtractor
from packages.agents.stage_2_enrichment.confidence import score_enriched_profile
from packages.agents.stage_2_enrichment.schemas import CrawledPageArtifact, ExtractedCompanyProfile
from packages.agents.stage_2_enrichment.taxonomy import (
    classify_industry_taxonomy,
    summarize_naics_coverage,
)


def test_supported_healthcare_categories() -> None:
    home_care = classify_industry_taxonomy(
        stage1_category="Home health care service", website_verified=False
    )
    assert home_care.taxonomy_code == "621610"
    assert home_care.naics_description == "Home Health Care Services"
    assert home_care.stage1_category == "Home health care service"

    clinic = classify_industry_taxonomy(stage1_category="Medical clinic", website_verified=False)
    assert clinic.taxonomy_code == "621111"

    dental = classify_industry_taxonomy(stage1_category="Dental clinic", website_verified=False)
    assert dental.taxonomy_code == "621210"

    hospital = classify_industry_taxonomy(stage1_category="General hospital", website_verified=False)
    assert hospital.taxonomy_code == "622110"


def test_supported_manufacturing_and_software_categories() -> None:
    # Broad Manufacturer / Manufacturing without specific activity must remain unmapped
    for broad in ("Manufacturer", "Manufacturing", "Chemical manufacturer"):
        broad_res = classify_industry_taxonomy(stage1_category=broad, website_verified=False)
        assert broad_res.taxonomy_code is None
        assert broad_res.stage1_category == broad
        assert broad_res.classification_status == "provisional"
        assert broad_res.unmapped_reason == "unsupported_or_ambiguous_category"

    # Specific machine-shop activities map to 332710
    for specific in ("Machine shop", "Tool & die shop", "CNC precision machining"):
        mfg = classify_industry_taxonomy(stage1_category=specific, website_verified=True)
        assert mfg.taxonomy_code == "332710"
        assert mfg.naics_description == "Machine Shops"
        assert mfg.classification_status == "verified"

    sw = classify_industry_taxonomy(stage1_category="Software company", website_verified=True)
    assert sw.taxonomy_code == "541511"
    assert sw.naics_description == "Custom Computer Programming Services"

    saas = classify_industry_taxonomy(stage1_category="SaaS", website_verified=True)
    assert saas.taxonomy_code == "513210"
    assert saas.naics_description == "Software Publishers"


def test_541810_advertising_rule_reachability() -> None:
    for cat in ("Digital marketing agencies", "Print advertising agencies", "Advertising agency"):
        res = classify_industry_taxonomy(stage1_category=cat, website_verified=False)
        assert res.taxonomy_code == "541810"
        assert res.naics_description == "Advertising Agencies"

    broad_adv = classify_industry_taxonomy(
        stage1_category="Advertising & Marketing – General Search", website_verified=False
    )
    assert broad_adv.taxonomy_code is None
    assert broad_adv.classification_status == "provisional"


def test_unsupported_category_returns_null_naics_and_no_541990_fallback() -> None:
    for cat in ("Non-profit organization", "Farm", "Other Specialized Business Activities"):
        res = classify_industry_taxonomy(stage1_category=cat, website_verified=False)
        assert res.taxonomy_code is None
        assert res.taxonomy_system is None
        assert res.naics_description is None
        assert res.stage1_category == cat
        assert res.primary_industry == cat
        assert res.classification_status == "provisional"
        assert res.unmapped_reason == "unsupported_or_ambiguous_category"
        assert res.taxonomy_code != "541990"


def test_verified_website_refines_unmapped_stage1_category() -> None:
    res = classify_industry_taxonomy(
        stage1_category="Other Specialized Business Activities",
        llm_primary_industry="Custom Software Development",
        text_evidence="We build custom software and web development platforms.",
        website_verified=True,
    )
    assert res.stage1_category == "Other Specialized Business Activities"
    assert res.taxonomy_code == "541511"
    assert res.classification_source == "verified_website"
    assert res.classification_status == "verified"
    assert res.industry_conflict is False


def test_conflicting_verified_website_records_conflict_and_preserves_stage1() -> None:
    res = classify_industry_taxonomy(
        stage1_category="Home health care service",
        llm_primary_industry="Software company",
        text_evidence="Custom software development and web development",
        website_verified=True,
    )
    assert res.stage1_category == "Home health care service"
    assert res.taxonomy_code == "621610"
    assert res.industry_conflict is True
    assert res.classification_status == "conflict"
    assert res.industry_conflict_reason is not None
    assert res.classification_confidence < 0.7


def test_unverified_website_never_overrides_or_classifies() -> None:
    res = classify_industry_taxonomy(
        stage1_category="Non-profit organization",
        llm_primary_industry="Enterprise Software",
        text_evidence="SaaS cloud software analytics",
        website_verified=False,
    )
    assert res.taxonomy_code is None
    assert res.primary_industry == "Non-profit organization"
    assert res.classification_status == "provisional"
    assert res.industry_conflict is False


def test_missing_business_category_handled_safely_and_deterministically() -> None:
    r1 = classify_industry_taxonomy(stage1_category=None, website_verified=False)
    r2 = classify_industry_taxonomy(stage1_category=None, website_verified=False)
    assert r1 == r2
    assert r1.taxonomy_code is None
    assert r1.classification_status == "unclassified"
    assert r1.classification_confidence == 0.0
    assert r1.unmapped_reason == "missing_category_and_evidence"


def test_confidence_scoring_and_coverage_summary() -> None:
    profile = ExtractedCompanyProfile(
        company_name="Acme Care",
        stage1_category="Home health care service",
        primary_industry="Home Health Care Services",
        taxonomy_code="621610",
        taxonomy_system="NAICS-2022",
        naics_description="Home Health Care Services",
        classification_source="stage1_and_verified_website",
        classification_confidence=0.92,
        classification_status="verified",
    )
    scores, overall = score_enriched_profile(
        profile, website_verified=True, llm_used=True, crawled_pages_count=2
    )
    assert scores["industry_taxonomy"] == 0.92
    assert overall > 0.5

    cov = summarize_naics_coverage(["Home health care service", "Non-profit organization", "Machine shop"])
    assert cov["total_reviewed"] == 3
    assert cov["unique_category_labels"] == 3
    assert cov["mapped_count"] == 2
    assert cov["unmapped_count"] == 1


async def test_extractor_preserves_classification_metadata_on_verified_crawl() -> None:
    extractor = AICompanyExtractor(ollama_client=None)
    page = CrawledPageArtifact(
        url="https://acmemfg.example/",
        final_url="https://acmemfg.example/",
        domain="acmemfg.example",
        http_status=200,
        html="<html><head><title>Acme CNC</title></head><body>Precision machining shop</body></html>",
        text_content="Precision machining shop",
        content_sha256="abc",
    )
    profile, _, _, _ = await extractor.extract_profile(
        raw_payload={"extracted": {"business_name": "Acme CNC", "category": "Machine shop"}},
        pages=[page],
        website_verified=True,
    )
    assert profile.stage1_category == "Machine shop"
    assert profile.taxonomy_code == "332710"
    assert profile.naics_description == "Machine Shops"
    assert profile.classification_status == "verified"
