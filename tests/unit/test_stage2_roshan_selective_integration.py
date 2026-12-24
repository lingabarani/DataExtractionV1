"""Unit tests for selectively ported dev/roshan Stage 2 capabilities."""

from __future__ import annotations

import asyncio
import json
from datetime import date
from pathlib import Path

import httpx

from packages.enrichment.certification_verifier import (
    DefaultCertificationVerifier,
    RegistryVerificationResult,
    extract_and_verify_certifications,
    extract_certification_claims,
    summarize_certification_coverage,
)
from packages.enrichment.confidence import score_enriched_profile
from packages.enrichment.industry_taxonomy import classify_industry_taxonomy
from packages.enrichment.query_generator import (
    DynamicSearXNGQueryGenerator,
    detect_industry_segment,
)
from packages.enrichment.query_prioritizer import QueryPrioritizationService
from packages.enrichment.query_templates import QUERY_TEMPLATE_REGISTRY
from packages.enrichment.schemas import (
    QUERY_CATEGORIES,
    CrawledPageArtifact,
    ExtractedCompanyProfile,
    GeneratedSearXNGQuery,
    Stage2OrganizationInput,
)
from packages.enrichment.search_executor import (
    InMemoryStage2SearchLedger,
    SearXNGMultiQueryExecutor,
    classify_search_result,
    normalize_search_result_url,
)
from services.discovery.src.dataextraction_discovery.adapters.search.searxng_client import (
    SearXNGClient,
)


def test_query_generator_covers_us_and_mexico_with_dedup_and_cap() -> None:
    assert len(QUERY_CATEGORIES) == 15
    assert len(QUERY_TEMPLATE_REGISTRY) >= 15

    assert detect_industry_segment("Hospital General") == "healthcare"
    assert detect_industry_segment("CNC Precision Machining") == "manufacturing"
    assert detect_industry_segment("Enterprise SaaS Platform") == "it"
    assert detect_industry_segment("Local Bakery") == "general"

    gen = DynamicSearXNGQueryGenerator(max_queries_per_org=10)

    us_org = Stage2OrganizationInput(
        organization_id="org-us-1",
        company_name="Acme Precision CNC",
        country="US",
        state="TX",
        city="Austin",
        business_category="Precision Machining",
        verified_domain="acmeprecision.com",
    )
    us_queries = gen.generate_for_organization(us_org)
    assert 1 <= len(us_queries) <= 10
    assert all(q.language == "en" for q in us_queries)
    assert any("site:acmeprecision.com" in q.query_text for q in us_queries)

    mx_org = Stage2OrganizationInput(
        organization_id="org-mx-1",
        company_name="Clinica Salud Integral",
        country="MX",
        state="NL",
        city="Monterrey",
        business_category="Clinica Medica",
    )
    mx_queries = gen.generate_for_organization(mx_org, max_queries=12)
    assert 1 <= len(mx_queries) <= 12
    assert any(q.language == "es" for q in mx_queries)


def test_query_prioritizer_deduplicates_whitespace_and_keeps_lowest_priority() -> None:
    prioritizer = QueryPrioritizationService(max_queries_per_org=5)
    q1 = GeneratedSearXNGQuery(
        organization_id="o1",
        query_id="q1",
        query_category="company_profile",
        query_text='  "Acme"   Austin  ',
        priority=5,
        country="US",
        language="en",
    )
    q2 = GeneratedSearXNGQuery(
        organization_id="o1",
        query_id="q2",
        query_category="company_profile",
        query_text='"Acme" Austin',
        priority=1,
        country="US",
        language="en",
    )
    res = prioritizer.optimize([q1, q2])
    assert len(res) == 1
    assert res[0].priority == 1


def test_multiquery_executor_persists_normalizes_classifies_and_resumes() -> None:
    norm = normalize_search_result_url(
        "https://acmeprecision.com/about?utm_source=bing&id=42#top",
        check_dns=False,
    )
    assert norm == "https://acmeprecision.com/about?id=42"
    assert (
        classify_search_result(
            norm,
            domain="acmeprecision.com",
            query_category="company_profile",
            verified_domain="acmeprecision.com",
        )
        == "official_website"
    )
    assert (
        classify_search_result(
            "https://linkedin.com/company/acme",
            domain="linkedin.com",
            query_category="social_media",
        )
        == "social_profile"
    )
    assert (
        classify_search_result(
            "https://www.sec.gov/edgar/browse/?CIK=123",
            domain="sec.gov",
            query_category="registration",
        )
        == "registry_directory"
    )

    calls: list[str] = []
    fail_second_once = {"failed": False}

    def handler(request: httpx.Request) -> httpx.Response:
        q = request.url.params.get("q", "")
        calls.append(q)
        if "services" in q and not fail_second_once["failed"]:
            fail_second_once["failed"] = True
            return httpx.Response(503, json={"error": "temporary"})
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "url": "https://acmeprecision.com/about?utm_source=searx",
                        "title": "About Acme Precision",
                        "content": "ISO 9001 certified CNC shop",
                        "engines": ["duckduckgo"],
                    },
                    {
                        "url": "https://www.linkedin.com/company/acme-precision",
                        "title": "Acme Precision | LinkedIn",
                        "content": "LinkedIn profile",
                        "engines": ["bing"],
                    },
                ]
            },
        )

    client = SearXNGClient(
        base_url="http://searxng.local:8080",
        http_transport=httpx.MockTransport(handler),
    )
    executor = SearXNGMultiQueryExecutor(client, max_retries=0, check_dns=False)
    ledger = InMemoryStage2SearchLedger()
    queries = [
        GeneratedSearXNGQuery(
            organization_id="org-1",
            query_id="sq_1",
            query_category="company_profile",
            query_text='"Acme Precision" about',
            priority=1,
            country="US",
            language="en",
        ),
        GeneratedSearXNGQuery(
            organization_id="org-1",
            query_id="sq_2",
            query_category="services",
            query_text='"Acme Precision" services',
            priority=2,
            country="US",
            language="en",
        ),
    ]

    first = asyncio.run(
        executor.execute_for_organization(
            ledger,
            organization_id="org-1",
            raw_observation_id="obs-1",
            run_id="run-1",
            queries=queries,
            verified_domain="acmeprecision.com",
        )
    )
    assert first.queries_completed == 1
    assert first.queries_failed == 1
    assert first.results_discovered == 2
    assert ledger.checkpoints[("org-1", "2.0.0")]["status"] == "partial"

    # Resume: only the failed query (sq_2) should be retried
    calls.clear()
    second = asyncio.run(
        executor.execute_for_organization(
            ledger,
            organization_id="org-1",
            raw_observation_id="obs-1",
            run_id="run-1",
            queries=queries,
            verified_domain="acmeprecision.com",
        )
    )
    assert len(calls) == 1
    assert "services" in calls[0]
    assert second.queries_completed == 2
    assert second.queries_failed == 0
    assert ledger.checkpoints[("org-1", "2.0.0")]["status"] == "search_completed"


class _FakeAuthProvider:
    name = "IAF-Mock-Registry"

    def __init__(self, status: str) -> None:
        self._status = status

    async def verify_claim(self, claim, *, company_name):  # type: ignore[no-untyped-def]
        return RegistryVerificationResult(
            status=self._status,
            verification_source=self.name,
            reason=f"registry_{self._status}",
            matched_company=company_name,
        )


def test_certification_extraction_and_verification() -> None:
    page = CrawledPageArtifact(
        url="https://acme-industrial.example/quality",
        final_url="https://acme-industrial.example/quality",
        domain="acme-industrial.example",
        http_status=200,
        html="<html><body>Acme Industrial is ISO 9001:2015 certified by BSI. Certificate No. CERT-9981. Valid until 2028-12-31.</body></html>",
        text_content="Acme Industrial is ISO 9001:2015 certified by BSI. Certificate No. CERT-9981. Valid until 2028-12-31.",
        title="Quality",
        content_sha256="sha-1",
    )
    claims = extract_certification_claims(
        [page],
        [],
        company_name="Acme Industrial",
        website_verified=True,
    )
    assert len(claims) >= 1
    assert claims[0].name == "ISO 9001"
    assert claims[0].standard == "ISO 9001:2015"
    assert claims[0].claim_type == "certification"
    assert claims[0].issuer == "BSI"

    promoted, verified_claims = asyncio.run(
        extract_and_verify_certifications(
            [page],
            [],
            company_name="Acme Industrial",
            website_verified=True,
            verifier=DefaultCertificationVerifier(providers=[_FakeAuthProvider("verified")]),
        )
    )
    assert "ISO 9001" in promoted
    assert verified_claims[0].verified is True
    assert verified_claims[0].verification_status == "verified"
    summary = summarize_certification_coverage(
        [ExtractedCompanyProfile(certification_claims=verified_claims)]
    )
    assert summary["verified_count"] >= 1


def test_expanded_taxonomy_confidence_and_migration_033() -> None:
    dentist = classify_industry_taxonomy(stage1_category="Odontologia Integral")
    assert dentist.matched is True
    assert dentist.taxonomy_code == "621210"

    unclassified = classify_industry_taxonomy(stage1_category="Miscellaneous Unknown Shop")
    assert unclassified.matched is False
    assert unclassified.taxonomy_code is None

    scores, overall = score_enriched_profile(
        {
            "company_name": "Acme",
            "taxonomy_code": "621210",
            "classification_confidence": 0.91,
            "summary": "Full service dental practice in Monterrey.",
        },
        website_verified=True,
        llm_used=False,
        crawled_pages_count=2,
    )
    assert scores["industry_taxonomy"] == 0.91
    assert overall > 0.5

    mig = Path("packages/infrastructure/migrations/034_stage2_multi_query.sql").read_text(encoding="utf-8")
    for tbl in (
        "staging_dataextraction.stage2_search_queries",
        "staging_dataextraction.stage2_search_results",
        "staging_dataextraction.stage2_query_result_links",
        "staging_dataextraction.stage2_organization_checkpoints",
    ):
        assert tbl in mig
