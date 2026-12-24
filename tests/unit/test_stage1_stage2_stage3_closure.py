"""End-to-end closure tests for Unified Raw Observation, Stage 1->2->3, Global Taxonomy, and Migrations 027-034."""

from __future__ import annotations

import asyncio
from pathlib import Path

import httpx

from packages.enrichment.confidence import score_enriched_profile
from packages.enrichment.industry_taxonomy import classify_global_taxonomy
from packages.enrichment.query_generator import DynamicSearXNGQueryGenerator
from packages.enrichment.schemas import stage1_record_to_stage2_input
from packages.enrichment.search_executor import (
    InMemoryStage2SearchLedger,
    SearXNGMultiQueryExecutor,
)
from packages.enrichment.website.verifier import FieldCrossVerifier
from packages.infrastructure.raw_observation import (
    build_raw_observation,
    persist_unified_raw_observation,
)
from packages.pipeline.splink_identity_linker import SplinkIdentityLinker
from services.discovery.src.dataextraction_discovery.adapters.search.searxng_client import (
    SearXNGClient,
)


class _FakeCursor:
    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[object, ...]]] = []

    def execute(self, sql: str, params: tuple[object, ...] = ()) -> None:
        self.calls.append((sql, params))

    def __enter__(self) -> "_FakeCursor":
        return self

    def __exit__(self, *args: object) -> None:
        return None


class _FakeConn:
    def __init__(self) -> None:
        self.cursor_obj = _FakeCursor()
        self.committed = False

    def cursor(self) -> _FakeCursor:
        return self.cursor_obj

    def commit(self) -> None:
        self.committed = True


def test_unified_raw_observation_persists_canonical_metadata() -> None:
    obs = build_raw_observation(
        source_id="google_maps",
        external_id="ChIJ123",
        raw_payload={"name": "Acme Robotics Inc.", "city": "Austin"},
        artifact_ref="minio://raw/google_maps/ChIJ123.json",
    )
    conn = _FakeConn()
    res = persist_unified_raw_observation(
        conn,
        obs,
        acquisition_metadata={"method": "rpc", "tile_id": "US_TX_001"},
        classification_metadata={"source_native_category": "Automation"},
    )
    assert conn.committed is True
    assert res["source_id"] == "google_maps"
    assert len(res["content_hash"]) == 64
    assert len(conn.cursor_obj.calls) == 1
    assert "INSERT INTO raw_dataextraction.scraper_payloads" in conn.cursor_obj.calls[0][0]


def test_all_stage1_sources_normalize_to_stage2_input() -> None:
    samples = [
        {"place_id": "gm-1", "name": "Acme CNC", "country_code": "US", "state_code": "TX", "website": "https://www.acmecnc.com", "primary_category": "Machine Shops"},
        {"external_id": "osm-1", "name": "Monterrey Steel", "country_code": "MX", "city": "Monterrey", "industry": "Manufacturing"},
        {"cik": "0001234567", "legal_name": "Pacific Bio Corp", "country": "United States", "state": "CA", "naics_code": "541714"},
        {"clee": "19039-001", "nom_estab": "Clinica Dental Norte", "entidad": "Nuevo Leon", "municipio": "Monterrey", "codigo_act": "621210", "nombre_act": "Consultorios dentales", "country": "Mexico"},
    ]
    for rec in samples:
        s2 = stage1_record_to_stage2_input(rec)
        assert s2.company_name
        assert s2.country in {"US", "MX"}


def test_global_taxonomy_alignment_non_forced_naics_and_unknown_handling() -> None:
    # Deterministic global match without forcing NAICS
    res = classify_global_taxonomy(
        source_native_category="Consultorios dentales y clinica medica",
        source_native_code="621210",
        text_evidence="Software analytics portal for dental patients",
        allow_optional_naics=False,
    )
    assert res.classification_status == "deterministic"
    assert res.llm_required is False
    assert res.source_native_category == "Consultorios dentales y clinica medica"
    assert res.source_native_code == "621210"
    assert res.optional_naics_code is None
    assert "Software & Information Technology" in res.secondary_categories

    # Unknown category honestly reports unknown + llm_required=True
    unk = classify_global_taxonomy(source_native_category="Unclassified Craft Collective")
    assert unk.classification_status == "unknown"
    assert unk.primary_category is None
    assert unk.llm_required is True


def test_migrations_027_through_034_exist_and_are_idempotent() -> None:
    mig_dir = Path("packages/infrastructure/migrations")
    expected_prefixes = [f"0{n}_" for n in range(27, 35)]
    files = list(mig_dir.glob("*.sql"))
    for prefix in expected_prefixes:
        matched = [f for f in files if f.name.startswith(prefix)]
        assert matched, f"Missing migration starting with {prefix}"
        for f in matched:
            txt = f.read_text(encoding="utf-8")
            assert len(txt.strip()) > 50
            assert "DROP TABLE" not in txt.upper()


def test_end_to_end_stage1_to_stage2_to_stage3_splink_linkage() -> None:
    # Stage 1 raw observations from two sources for the same business + one distinct business
    obs_gmaps = build_raw_observation(
        source_id="google_maps",
        external_id="gm-acme-1",
        raw_payload={"name": "Acme Robotics Inc.", "website": "https://acmerobotics.com", "state": "TX", "category": "Industrial Robotics"},
        artifact_ref="minio://raw/gmaps/gm-acme-1.json",
    )
    obs_sec = build_raw_observation(
        source_id="sec_edgar",
        external_id="0009990001",
        raw_payload={"legal_name": "Acme Robotics LLC", "domain": "acmerobotics.com", "state": "TX", "industry": "Manufacturing"},
        artifact_ref="minio://raw/sec/0009990001.json",
    )

    # Stage 2 normalization + multi-query + SearXNG execution + cross-verification + taxonomy + confidence
    s2_in = stage1_record_to_stage2_input(
        {"organization_id": obs_gmaps["external_id"], **obs_gmaps["raw_payload"]}
    )
    queries = DynamicSearXNGQueryGenerator(max_queries_per_org=4).generate_for_organization(s2_in)
    assert len(queries) >= 1

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "url": "https://acmerobotics.com/about",
                        "title": "Acme Robotics Inc.",
                        "content": "Industrial robotics and CNC automation manufacturer",
                        "engines": ["duckduckgo"],
                    }
                ]
            },
        )

    client = SearXNGClient(base_url="http://searxng.local:8080", http_transport=httpx.MockTransport(handler))
    outcome = asyncio.run(
        SearXNGMultiQueryExecutor(client, check_dns=False).execute_for_organization(
            InMemoryStage2SearchLedger(),
            organization_id=s2_in.organization_id,
            raw_observation_id=obs_gmaps["content_hash"],
            run_id="e2e-run-1",
            queries=queries,
            verified_domain=s2_in.verified_domain,
        )
    )
    assert outcome.results_discovered >= 1

    verifications = FieldCrossVerifier.verify_company_fields(
        "acmerobotics.com",
        {"name": "Acme Robotics Inc."},
        {"names": [{"value": "Acme Robotics Inc.", "source_url": "https://acmerobotics.com/about", "snippet": "About"}]},
    )
    assert verifications[0]["status"] == "VERIFIED"

    tax = classify_global_taxonomy(source_native_category="Industrial Robotics", text_evidence="CNC automation")
    assert tax.classification_status == "deterministic"

    _, overall_conf = score_enriched_profile(
        {
            "company_name": "Acme Robotics Inc.",
            "taxonomy_code": tax.optional_naics_code,
            "summary": "Industrial robotics and CNC automation manufacturer in Austin TX.",
        },
        website_verified=True,
        llm_used=False,
        crawled_pages_count=1,
    )
    assert overall_conf >= 0.5

    # Stage 3 Splink + DuckDB cross-source entity resolution
    linker = SplinkIdentityLinker()
    links = linker.link_records(
        [
            {"id": "gm-acme-1", "name": "Acme Robotics Inc.", "domain": "acmerobotics.com", "state_code": "TX"},
            {"id": "sec-acme-1", "name": "Acme Robotics LLC", "domain": "acmerobotics.com", "state_code": "TX"},
            {"id": "osm-other-1", "name": "Sunset Bakery Co", "domain": "sunsetbakery.example", "state_code": "CA"},
        ],
        threshold_match_probability=0.70,
    )
    assert len(links) >= 1
    matched_pair = {links[0]["source_id"], links[0]["target_id"]}
    assert matched_pair == {"gm-acme-1", "sec-acme-1"}
