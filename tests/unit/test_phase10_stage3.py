"""Phase 10 Stage 3 tests: normalization, blocking, Splink/RapidFuzz, clustering, merge/unmerge."""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Iterator

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker

from packages.agents.stage_3_identity import (
    NormalizedEntityCandidate,
    PairwiseMatchEdge,
    SplinkEntityMatcher,
    Stage3ResolutionService,
    build_candidate_pairs,
    cluster_entities,
    compute_pairwise_similarity,
    normalize_address,
    normalize_company_name,
    normalize_domain,
    normalize_phone,
)
from packages.database.base import Base
from packages.database.domains import ALL_DOMAINS
from packages.database.models import (
    CanonicalOrganization,
    EnrichedCompanyObservation,
    EntityMergeHistory,
    OrganizationSourceLink,
    RawObservation,
    SourceDefinition,
)
from packages.database.repositories import IdentityResolutionRepository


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


def test_us_and_mexico_normalizers() -> None:
    assert normalize_company_name("Lone Star Precision Manufacturing, L.L.C.") == (
        "lone star precision manufacturing"
    )
    assert normalize_company_name("Grupo Industrial Reforma, S.A. de C.V.") == (
        "grupo industrial reforma"
    )
    assert normalize_company_name("Tecnología Avanzada & Logística S. de R.L.") == (
        "tecnologia avanzada and logistica"
    )

    addr = normalize_address(
        "Av. Paseo de la Reforma 296, 06600 Cuauhtemoc, Mexico",
        state="CMX",
        country="MX",
    )
    assert "ave paseo de la reforma 296" in addr.normalized_line
    assert addr.postal_code == "06600"
    assert addr.state_code == "CMX"

    assert normalize_domain("https://www.sub.PacificBay.com/about") == "pacificbay.com"
    assert normalize_phone("(512) 555-0141", country_code="US") == "+15125550141"
    assert normalize_phone("55-5550-0105", country_code="MX") == "+525555500105"


def test_blocking_conflicting_domain_guard_and_transitive_split() -> None:
    src_uuid = uuid.uuid4()
    c1 = NormalizedEntityCandidate(
        unique_id="1",
        observation_id=uuid.uuid4(),
        enriched_observation_id=None,
        source_id=src_uuid,
        source_key="google_maps_places",
        source_channel="google_maps",
        external_record_id="gm-1",
        raw_name="Alpha Suite Tech LLC",
        normalized_name="alpha suite tech",
        normalized_domain="alphatech.example",
        normalized_phone=None,
        normalized_address="100 congress ave austin tx 78701",
        country_code="US",
        state_code="TX",
        city="austin",
        postal_code="78701",
        primary_industry="Software",
        taxonomy_code="541511",
        website_url="https://alphatech.example",
        website_verified=True,
        source_confidence=0.9,
        blocking_keys=("dom:alphatech.example", "stzip:US:TX:78701"),
    )
    # Co-located distinct company sharing address/ZIP/name prefix, different verified domain
    c2 = NormalizedEntityCandidate(
        unique_id="2",
        observation_id=uuid.uuid4(),
        enriched_observation_id=None,
        source_id=src_uuid,
        source_key="sec_edgar_us",
        source_channel="open_directory",
        external_record_id="sec-2",
        raw_name="Alpha Suite Bio Inc",
        normalized_name="alpha suite bio",
        normalized_domain="alphasuitebio.example",
        normalized_phone=None,
        normalized_address="100 congress ave austin tx 78701",
        country_code="US",
        state_code="TX",
        city="austin",
        postal_code="78701",
        primary_industry="Biotech",
        taxonomy_code="541714",
        website_url="https://alphasuitebio.example",
        website_verified=True,
        source_confidence=0.9,
        blocking_keys=("dom:alphasuitebio.example", "stzip:US:TX:78701"),
    )
    pairs = build_candidate_pairs([c1, c2])
    assert len(pairs) == 1
    sim = compute_pairwise_similarity(c1, c2)
    assert sim.conflicting_domain is True
    assert sim.combined_score == 0.0

    # Transitive chain c1 -- bridge(no domain) -- c2 should still split on conflicting domain
    bridge = NormalizedEntityCandidate(
        unique_id="3",
        observation_id=uuid.uuid4(),
        enriched_observation_id=None,
        source_id=src_uuid,
        source_key="sec_edgar_us",
        source_channel="open_directory",
        external_record_id="sec-3",
        raw_name="Alpha Suite Holding",
        normalized_name="alpha suite holding",
        normalized_domain=None,
        normalized_phone=None,
        normalized_address="100 congress ave austin tx 78701",
        country_code="US",
        state_code="TX",
        city="austin",
        postal_code="78701",
        primary_industry="Software",
        taxonomy_code="541511",
        website_url=None,
        website_verified=False,
        source_confidence=0.6,
        blocking_keys=("stzip:US:TX:78701",),
    )
    edges = [
        PairwiseMatchEdge("1", "3", 0.85, 0.85, 0.85, ("stzip",), sim),
        PairwiseMatchEdge("3", "2", 0.65, 0.70, 0.68, ("stzip",), sim),
    ]
    clusters = cluster_entities([c1, c2, bridge], edges)
    # c1 and c2 must never end up in the same cluster
    assert len(clusters) == 2


def test_stage3_end_to_end_splink_clustering_merge_and_unmerge(
    sqlite_session: Session,
    tmp_path: Path,
) -> None:
    gm_src = SourceDefinition(
        source_key="google_maps_places",
        display_name="Google Maps",
        channel="google_maps",
        connector_class="example.GM",
        country_scope=["US", "MX"],
    )
    sec_src = SourceDefinition(
        source_key="sec_edgar_us",
        display_name="SEC EDGAR",
        channel="open_directory",
        connector_class="example.SEC",
        country_scope=["US"],
    )
    denue_src = SourceDefinition(
        source_key="inegi_denue_mx",
        display_name="INEGI DENUE",
        channel="open_directory",
        connector_class="example.DENUE",
        country_scope=["MX"],
    )
    sqlite_session.add_all([gm_src, sec_src, denue_src])
    sqlite_session.flush()

    obs_gm_tx = RawObservation(
        source_id=gm_src.id,
        source_key="google_maps_places",
        source_channel="google_maps",
        run_id="r1",
        external_record_id="gmaps_us_tx_001",
        country_code="US",
        state_code="TX",
        payload_sha256="sha-gm-tx",
        payload_json={
            "raw": {"business_name": "Lone Star Precision Manufacturing LLC"},
            "extracted": {
                "business_name": "Lone Star Precision Manufacturing LLC",
                "address": "1420 Industrial Blvd, Austin, TX 78745",
                "city": "Austin",
                "state": "TX",
                "postal_code": "78745",
                "country": "US",
                "phone": "+1-512-555-0141",
                "website": "https://lonestarprecision.example",
            },
        },
    )
    obs_sec_tx = RawObservation(
        source_id=sec_src.id,
        source_key="sec_edgar_us",
        source_channel="open_directory",
        run_id="r2",
        external_record_id="0001900001",
        country_code="US",
        state_code="TX",
        payload_sha256="sha-sec-tx",
        payload_json={
            "raw": {"company_name": "Lone Star Precision Manufacturing Corp"},
            "extracted": {
                "business_name": "Lone Star Precision Manufacturing Corp",
                "address": "1420 Industrial Boulevard",
                "city": "Austin",
                "state": "TX",
                "postal_code": "78745",
                "country": "US",
                "website": "https://www.lonestarprecision.example/",
            },
        },
    )
    obs_gm_mx = RawObservation(
        source_id=gm_src.id,
        source_key="google_maps_places",
        source_channel="google_maps",
        run_id="r3",
        external_record_id="gmaps_mx_cmx_005",
        country_code="MX",
        state_code="CMX",
        payload_sha256="sha-gm-mx",
        payload_json={
            "raw": {"business_name": "Grupo Industrial Reforma SA de CV"},
            "extracted": {
                "business_name": "Grupo Industrial Reforma SA de CV",
                "address": "Av. Paseo de la Reforma 296, 06600 Ciudad de Mexico",
                "city": "Ciudad de Mexico",
                "state": "CMX",
                "postal_code": "06600",
                "country": "MX",
                "phone": "+52-55-5550-0105",
                "website": "https://industrialreforma.example",
            },
        },
    )
    obs_denue_mx = RawObservation(
        source_id=denue_src.id,
        source_key="inegi_denue_mx",
        source_channel="open_directory",
        run_id="r4",
        external_record_id="DENUE-CMX-9001",
        country_code="MX",
        state_code="CMX",
        payload_sha256="sha-denue-mx",
        payload_json={
            "raw": {"Nombre": "Grupo Industrial Reforma S.A. de C.V."},
            "extracted": {
                "business_name": "Grupo Industrial Reforma S.A. de C.V.",
                "city": "Cuauhtemoc",
                "state": "CMX",
                "postal_code": "06600",
                "country": "MX",
                "phone": "55-5550-0105",
                "website": "https://industrialreforma.example",
            },
        },
    )
    # Co-located distinct Austin company sharing exact street address but different domain
    obs_other_tx = RawObservation(
        source_id=gm_src.id,
        source_key="google_maps_places",
        source_channel="google_maps",
        run_id="r5",
        external_record_id="gmaps_us_tx_distinct",
        country_code="US",
        state_code="TX",
        payload_sha256="sha-other-tx",
        payload_json={
            "raw": {"business_name": "Capitol Additive Labs LLC"},
            "extracted": {
                "business_name": "Capitol Additive Labs LLC",
                "address": "1420 Industrial Blvd, Austin, TX 78745",
                "city": "Austin",
                "state": "TX",
                "postal_code": "78745",
                "country": "US",
                "phone": "+1-512-555-0199",
                "website": "https://capitoladditive.example",
            },
        },
    )
    sqlite_session.add_all([obs_gm_tx, obs_sec_tx, obs_gm_mx, obs_denue_mx, obs_other_tx])
    sqlite_session.flush()

    # Add Stage 2 enrichment for Google Maps Lone Star to verify enriched survivorship priority
    enr_tx = EnrichedCompanyObservation(
        observation_id=obs_gm_tx.id,
        source_key="google_maps_places",
        source_channel="google_maps",
        run_id="s2-1",
        extraction_version="2.0.0",
        canonical_domain="lonestarprecision.example",
        website_url="https://lonestarprecision.example/",
        website_verified=True,
        company_name="Lone Star Precision Manufacturing LLC",
        primary_industry="Industrial Manufacturing",
        taxonomy_code="332710",
        overall_confidence=0.92,
    )
    sqlite_session.add(enr_tx)
    sqlite_session.commit()

    service = Stage3ResolutionService(
        matcher=SplinkEntityMatcher(combined_match_threshold=0.78),
        staging_root=tmp_path,
    )
    summary = service.resolve_entities(sqlite_session, run_id="p10-unit-run")

    assert summary.observations_evaluated == 5
    # 5 observations resolve into 3 canonical organizations (Lone Star pair, Reforma pair, Capitol singleton)
    assert summary.canonical_organizations_count == 3
    assert summary.cross_source_clusters_count == 2
    assert (tmp_path / "identity" / "p10-unit-run.json").exists()

    # Verify original source links & provenance preserved intact
    links = sqlite_session.scalars(select(OrganizationSourceLink)).all()
    assert len(links) == 5
    assert {lnk.external_record_id for lnk in links} == {
        "gmaps_us_tx_001",
        "0001900001",
        "gmaps_mx_cmx_005",
        "DENUE-CMX-9001",
        "gmaps_us_tx_distinct",
    }

    lonestar_org = sqlite_session.scalar(
        select(CanonicalOrganization).where(
            CanonicalOrganization.primary_domain == "lonestarprecision.example"
        )
    )
    assert lonestar_org is not None
    assert lonestar_org.source_count == 2
    assert lonestar_org.taxonomy_code == "332710"

    # Unmerge SEC EDGAR observation cleanly into its own active CanonicalOrganization
    old_org, split_org = service.unmerge_source_observation(
        sqlite_session,
        observation_id=obs_sec_tx.id,
        reason="Holding company subsidiary separation",
        actor="qa_reviewer",
    )
    assert old_org.source_count == 1
    assert split_org.source_count == 1
    assert split_org.canonical_org_id != old_org.canonical_org_id
    assert split_org.status == "active"

    unmerge_history = sqlite_session.scalars(
        select(EntityMergeHistory).where(
            EntityMergeHistory.operation == "unmerge",
            EntityMergeHistory.observation_id == obs_sec_tx.id,
        )
    ).all()
    assert len(unmerge_history) == 1

    # Re-merge split org back cleanly via operator merge
    merged_back = service.merge_canonical_organizations(
        sqlite_session,
        source_org_uuid=split_org.id,
        target_org_uuid=old_org.id,
        reason="Confirmed wholly owned parent entity",
        actor="qa_reviewer",
    )
    assert merged_back.source_count == 2
    reloaded_split = IdentityResolutionRepository(sqlite_session).get(split_org.id)
    assert reloaded_split is not None
    assert reloaded_split.status == "merged"
    assert reloaded_split.merged_into_org_id == old_org.id
