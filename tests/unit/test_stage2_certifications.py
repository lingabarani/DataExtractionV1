"""Task 3 tests: certification claim extraction, verification outcomes, and retry idempotency."""

from __future__ import annotations

from datetime import date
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
)
from packages.agents.stage_2_enrichment.certification_verifier import (
    DefaultCertificationVerifier,
    RegistryVerificationResult,
    extract_and_verify_certifications,
    extract_certification_claims,
    summarize_certification_coverage,
)
from packages.agents.stage_2_enrichment.schemas import (
    CrawledPageArtifact,
    ExtractedCompanyProfile,
)
from packages.core.config import PlatformSettings
from packages.database.base import Base
from packages.database.domains import ALL_DOMAINS
from packages.database.models import EnrichedCompanyObservation, RawObservation, SourceDefinition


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


def _page(url: str, text: str, title: str = "Quality & Compliance") -> CrawledPageArtifact:
    return CrawledPageArtifact(
        url=url,
        final_url=url,
        domain="acme-industrial.example",
        http_status=200,
        html=f"<html><head><title>{title}</title></head><body>{text}</body></html>",
        text_content=text,
        title=title,
        content_sha256="sha-page-1",
    )


class _FakeAuthProvider:
    name = "IAF-Mock-Registry"

    def __init__(self, outcome: str, matched_company: str | None = None, exc: Exception | None = None) -> None:
        self._outcome = outcome
        self._matched_company = matched_company
        self._exc = exc

    async def verify_claim(self, claim, *, company_name):  # type: ignore[no-untyped-def]
        if self._exc is not None:
            raise self._exc
        return RegistryVerificationResult(
            status=self._outcome,
            verification_source=self.name,
            reason=f"registry_{self._outcome}",
            matched_company=self._matched_company,
        )


def test_extract_multiple_certifications_with_full_and_missing_fields() -> None:
    text = (
        "Acme Industrial is ISO 9001:2015 certified by BSI, Certificate No. FM-90123, "
        "Issued: 2024-01-15, Valid until: 2027-01-14, Scope: Precision CNC machining. "
        "We also maintain ISO 14001 and ISO 45001 certification, SOC 2 Type II compliance, "
        "and CMMI Level 3 certification."
    )
    claims = extract_certification_claims(
        [_page("https://acme-industrial.example/quality", text)],
        ["ISO 27001"],
        company_name="Acme Industrial",
        website_verified=True,
    )
    by_name = {c.name: c for c in claims}
    assert {"ISO 9001", "ISO 14001", "ISO 45001", "SOC 2", "CMMI", "ISO 27001"}.issubset(
        set(by_name)
    )
    iso9001 = by_name["ISO 9001"]
    assert iso9001.standard == "ISO 9001:2015"
    assert iso9001.issuer == "BSI"
    assert iso9001.certificate_number == "FM-90123"
    assert iso9001.issue_date == "2024-01-15"
    assert iso9001.expiry_date == "2027-01-14"
    assert iso9001.scope == "Precision CNC machining"
    assert iso9001.source_url == "https://acme-industrial.example/quality"
    assert iso9001.verification_status == "claimed"
    assert iso9001.verified is False

    # Missing issuer, certificate number, and validity dates are preserved as None (not expired)
    iso14001 = by_name["ISO 14001"]
    assert iso14001.issuer is None
    assert iso14001.certificate_number is None
    assert iso14001.expiry_date is None
    assert iso14001.verification_status == "claimed"


def test_unverified_website_produces_no_certification_claims() -> None:
    claims = extract_certification_claims(
        [_page("https://thirdparty.example/acme", "ISO 9001:2015 certified by BSI")],
        ["ISO 9001"],
        company_name="Acme Industrial",
        website_verified=False,
    )
    assert claims == []


async def test_verification_outcomes_verified_expired_unavailable_and_conflict() -> None:
    page = _page(
        "https://acme-industrial.example/quality",
        "ISO 9001:2015 certified by BSI, Certificate No. FM-90123, Valid until: 2027-01-14.",
    )

    # 1. Authoritative verification succeeds
    _, verified_claims = await extract_and_verify_certifications(
        [page],
        [],
        company_name="Acme Industrial",
        website_verified=True,
        verifier=DefaultCertificationVerifier([_FakeAuthProvider("verified", "Acme Industrial")]),
    )
    assert verified_claims[0].verification_status == "verified"
    assert verified_claims[0].verified is True
    assert verified_claims[0].verification_source == "IAF-Mock-Registry"

    # 2. Unavailable verification source -> unable_to_verify, preserves claim
    _, unavail_claims = await extract_and_verify_certifications(
        [page],
        [],
        company_name="Acme Industrial",
        website_verified=True,
        verifier=DefaultCertificationVerifier([_FakeAuthProvider("unable_to_verify", exc=TimeoutError())]),
    )
    assert unavail_claims[0].verification_status == "unable_to_verify"
    assert unavail_claims[0].verified is False
    assert unavail_claims[0].certificate_number == "FM-90123"

    # 3. Conflicting company identity in registry -> unverified
    _, conflict_claims = await extract_and_verify_certifications(
        [page],
        [],
        company_name="Acme Industrial",
        website_verified=True,
        verifier=DefaultCertificationVerifier([_FakeAuthProvider("verified", "Different Corp LLC")]),
    )
    assert conflict_claims[0].verification_status == "unverified"
    assert conflict_claims[0].verified is False
    assert "conflicting_company_identity" in (conflict_claims[0].verification_reason or "")

    # 4. Expired certificate by expiry_date
    expired_page = _page(
        "https://acme-industrial.example/old",
        "ISO 9001 certified, Valid until: 2020-01-01.",
    )
    raw = extract_certification_claims(
        [expired_page], [], company_name="Acme Industrial", website_verified=True
    )
    res_exp = await DefaultCertificationVerifier().verify(
        raw[0], company_name="Acme Industrial", today=date(2026, 12, 22)
    )
    assert res_exp.verification_status == "expired"
    assert res_exp.verified is False


async def test_certification_failure_does_not_block_enrichment_and_retries_are_idempotent(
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
        run_id="r-cert-retry",
        external_record_id="gmap-cert-retry",
        country_code="US",
        state_code="TX",
        payload_sha256="sha-cert-retry",
        payload_json={
            "extracted": {
                "business_name": "Acme CNC",
                "category": "Machine shop",
                "website": "https://acmecnc.example",
                "country": "US",
            }
        },
    )
    sqlite_session.add(obs)
    sqlite_session.flush()

    html = "<html><head><title>Acme CNC</title></head><body>Acme CNC is ISO 9001 certified.</body></html>"
    mock_web = httpx.MockTransport(
        lambda req: (
            httpx.Response(200, text="User-agent: *\nAllow: /\n")
            if req.url.path == "/robots.txt"
            else httpx.Response(200, text=html, headers={"content-type": "text/html"})
        )
    )
    settings = PlatformSettings(environment="development", ollama_enabled=False, _env_file=None)
    service = Stage2EnrichmentService(
        settings=settings,
        discovery=WebsiteDiscoveryService(http_transport=mock_web),
        crawler=SafeWebsiteCrawler(http_transport=mock_web),
        extractor=AICompanyExtractor(ollama_client=None),
        staging_root=tmp_path,
    )

    # Run twice (simulating retry) -> idempotent single EnrichedCompanyObservation, no duplicate claims
    r1 = await service.enrich_observation(sqlite_session, obs, run_id="r-cert-retry", verify_website=True)
    r2 = await service.enrich_observation(sqlite_session, obs, run_id="r-cert-retry", verify_website=True)
    assert r1.enriched_record_id == r2.enriched_record_id
    assert len(r2.profile.certification_claims) == 1

    rows = sqlite_session.scalars(
        select(EnrichedCompanyObservation).where(EnrichedCompanyObservation.observation_id == obs.id)
    ).all()
    assert len(rows) == 1

    # Broken certification verifier must not stop enrichment
    class _BrokenVerifier(DefaultCertificationVerifier):
        async def verify(self, claim, *, company_name, today=None):  # type: ignore[override]
            raise RuntimeError("boom")

    broken_ext = AICompanyExtractor(ollama_client=None, certification_verifier=_BrokenVerifier())
    prof, _, _, _ = await broken_ext.extract_profile(
        raw_payload=obs.payload_json,
        pages=[_page("https://acmecnc.example/", "Acme CNC is ISO 9001 certified.")],
        website_verified=True,
    )
    assert prof.company_name == "Acme CNC"
    assert prof.taxonomy_code == "332710"
    assert prof.certification_claims == []


def test_certification_coverage_summary() -> None:
    p1 = ExtractedCompanyProfile(
        company_name="A",
        certification_claims=extract_certification_claims(
            [_page("https://a.example/", "ISO 9001 certified by BSI")], [], website_verified=True
        ),
    )
    p2 = ExtractedCompanyProfile(company_name="B", certification_claims=[])
    report = summarize_certification_coverage([p1, p2])
    assert report["total_companies_processed"] == 2
    assert report["companies_with_claims"] == 1
    assert report["total_claims_extracted"] == 1
    assert report["claimed_count"] == 1
    assert report["verified_count"] == 0
