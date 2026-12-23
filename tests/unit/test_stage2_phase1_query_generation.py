"""Unit tests for Stage 2 Phase 1: Organization Input Loader + Dynamic SearXNG Query Generator."""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from packages.agents.stage_2_enrichment import (
    QUERY_CATEGORIES,
    QUERY_TEMPLATE_REGISTRY,
    DynamicSearXNGQueryGenerator,
    QueryPrioritizationService,
    Stage2OrganizationInput,
    Stage2OrganizationInputLoader,
)
from packages.database.base import Base
from packages.database.domains import ALL_DOMAINS
from packages.database.models import (
    GoogleMapsDiscoveredBusiness,
    GoogleMapsGeoTile,
    GoogleMapsScrapeTask,
    RawObservation,
)
from packages.database.repositories import EnrichmentRepository, SourceRegistryRepository


def _create_sqlite_session() -> Session:
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        future=True,
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    with engine.begin() as conn:
        for dom in ALL_DOMAINS:
            conn.exec_driver_sql(f"ATTACH DATABASE ':memory:' AS {dom}")
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    return factory()


def _seed_stage1_orgs(session: Session) -> list[GoogleMapsDiscoveredBusiness]:
    src = SourceRegistryRepository(session).upsert_source(
        source_key="google_maps_places",
        display_name="Google Maps",
        channel="google_maps",
        connector_class="packages.agents.stage_1_discovery.google_maps.GoogleMapsConnector",
        country_scope=["US", "MX"],
    )
    tile = GoogleMapsGeoTile(
        tile_id="US_RI_R000_C000",
        country_code="US",
        state_code="RI",
        state_name="Rhode Island",
        row_idx=0,
        col_idx=0,
        min_lat=41.1,
        max_lat=42.0,
        min_lon=-71.9,
        max_lon=-71.1,
        center_lat=41.55,
        center_lon=-71.5,
        radius_km=40.0,
        overlap_km=5.0,
        boundary_method="polygon_grid",
    )
    session.add(tile)
    session.flush()

    task = GoogleMapsScrapeTask(
        run_id="run-s1-seed",
        task_key="US:RI:CAT001:SUB001:t0",
        source_id=src.id,
        geo_tile_uuid=tile.id,
        country_code="US",
        state_code="RI",
        state_name="Rhode Island",
        category_id="CAT001",
        category_name="Healthcare",
        subcategory_id="SUB001",
        subcategory_name="Hospitals",
        tile_id=tile.tile_id,
        search_query="hospitals",
        search_language="en",
        status="completed",
    )
    session.add(task)
    session.flush()

    specs: list[dict[str, Any]] = [
        {
            "place_id": "ChIJ_health_us",
            "name": "Providence Regional Medical Center",
            "country_code": "US",
            "state_code": "RI",
            "state_name": "Rhode Island",
            "city": "Providence",
            "category_id": "CAT_HLTH",
            "category_name": "Healthcare",
            "primary_category": "Hospital",
            "website": "https://www.providencemedical.org/about",
            "phone": "+1-401-555-0101",
        },
        {
            "place_id": "ChIJ_mfg_us",
            "name": "Apex Precision Manufacturing Inc",
            "country_code": "US",
            "state_code": "TX",
            "state_name": "Texas",
            "city": "Austin",
            "category_id": "CAT_MFG",
            "category_name": "Manufacturing",
            "primary_category": "Industrial Equipment Manufacturer",
            "website": "https://apexprecision.com",
            "phone": "+1-512-555-0199",
        },
        {
            "place_id": "ChIJ_it_us",
            "name": "CloudPulse Software Systems",
            "country_code": "US",
            "state_code": "CA",
            "state_name": "California",
            "city": "San Jose",
            "category_id": "CAT_IT",
            "category_name": "Information Technology",
            "primary_category": "SaaS Software Company",
            "website": "https://cloudpulse.io",
            "phone": "+1-408-555-0144",
        },
        {
            "place_id": "ChIJ_mx_mfg",
            "name": "Manufacturas Industriales del Bajio",
            "country_code": "MX",
            "state_code": "GUA",
            "state_name": "Guanajuato",
            "city": "Leon",
            "category_id": "CAT_MFG",
            "category_name": "Manufacturing",
            "primary_category": "Fabrica Industrial",
            "website": "https://www.facebook.com/mibajio",  # non-company social URL should not become verified_domain
            "phone": "+52-477-555-0122",
        },
    ]

    created: list[GoogleMapsDiscoveredBusiness] = []
    for spec in specs:
        obs = RawObservation(
            source_id=src.id,
            source_key="google_maps_places",
            source_channel="google_maps",
            run_id="run-s1-seed",
            external_record_id=spec["place_id"],
            country_code=spec["country_code"],
            state_code=spec["state_code"],
            payload_sha256=uuid.uuid4().hex + uuid.uuid4().hex,
            payload_json={"name": spec["name"]},
            raw_storage_uri=f"file:///tmp/{spec['place_id']}.json",
        )
        session.add(obs)
        session.flush()

        biz = GoogleMapsDiscoveredBusiness(
            raw_observation_id=obs.id,
            task_id=task.id,
            source_id=src.id,
            run_id="run-s1-seed",
            country_code=spec["country_code"],
            state_code=spec["state_code"],
            state_name=spec["state_name"],
            category_id=spec["category_id"],
            category_name=spec["category_name"],
            subcategory_id=spec["category_id"],
            subcategory_name=spec["category_name"],
            tile_id=tile.tile_id,
            place_id=spec["place_id"],
            business_name=spec["name"],
            primary_category=spec["primary_category"],
            city=spec["city"],
            phone=spec["phone"],
            website=spec["website"],
        )
        session.add(biz)
        session.flush()
        created.append(biz)

    # Mark CloudPulse as already enriched in Stage 2 so skip_completed can be verified
    EnrichmentRepository(session).upsert_enriched_observation(
        observation_id=created[2].raw_observation_id,
        crawl_evidence_id=None,
        source_key="google_maps_places",
        source_channel="google_maps",
        run_id="run-s2-prev",
        extraction_version="2.0.0",
        company_name=created[2].business_name,
    )
    session.commit()
    return created


def test_template_registry_covers_all_15_categories() -> None:
    covered = {t.category for t in QUERY_TEMPLATE_REGISTRY}
    assert len(QUERY_CATEGORIES) == 15
    assert covered == set(QUERY_CATEGORIES)


def test_input_loader_filters_batches_and_skips_completed() -> None:
    session = _create_sqlite_session()
    seeded = _seed_stage1_orgs(session)
    loader = Stage2OrganizationInputLoader(session, extraction_version="2.0.0")

    # Pending only -> excludes CloudPulse (already enriched)
    pending_batches = list(loader.iter_batches(batch_size=2, processing_status="pending"))
    assert [len(b) for b in pending_batches] == [2, 1]
    pending_ids = {org.organization_id for batch in pending_batches for org in batch}
    assert seeded[2].id not in pending_ids
    assert seeded[0].id in pending_ids
    assert seeded[1].id in pending_ids
    assert seeded[3].id in pending_ids

    # Country & state filter
    mx_only = loader.load_batch(country_codes=["MX"], state_codes=["GUA"])
    assert len(mx_only) == 1
    assert mx_only[0].organization_id == seeded[3].id
    assert mx_only[0].verified_domain is None  # facebook.com filtered out

    # Category filter
    mfg_pending = loader.load_batch(category_filters=["CAT_MFG"], processing_status="pending")
    assert len(mfg_pending) == 2

    # Completed filter
    completed = loader.load_batch(processing_status="completed", skip_completed=False)
    assert len(completed) == 1
    assert completed[0].organization_id == seeded[2].id
    assert completed[0].verified_domain == "cloudpulse.io"


def test_dynamic_query_generation_across_industries_and_countries() -> None:
    gen = DynamicSearXNGQueryGenerator(
        prioritizer=QueryPrioritizationService(max_queries_per_org=30)
    )

    health_org = Stage2OrganizationInput(
        organization_id=uuid.uuid4(),
        company_name="Providence Regional Medical Center",
        country="US",
        state="RI",
        state_name="Rhode Island",
        city="Providence",
        business_category="Hospital",
        website="https://www.providencemedical.org",
        verified_domain="providencemedical.org",
    )
    mfg_org = Stage2OrganizationInput(
        organization_id=uuid.uuid4(),
        company_name="Apex Precision Manufacturing Inc",
        country="US",
        state="TX",
        state_name="Texas",
        city="Austin",
        business_category="Industrial Equipment Manufacturer",
        website="https://apexprecision.com",
        verified_domain="apexprecision.com",
    )
    it_org = Stage2OrganizationInput(
        organization_id=uuid.uuid4(),
        company_name="CloudPulse Software Systems",
        country="US",
        state="CA",
        state_name="California",
        city="San Jose",
        business_category="SaaS Software Company",
        website="https://cloudpulse.io",
        verified_domain="cloudpulse.io",
    )
    mx_org = Stage2OrganizationInput(
        organization_id=uuid.uuid4(),
        company_name="Manufacturas Industriales del Bajio",
        country="MX",
        state="GUA",
        state_name="Guanajuato",
        city="Leon",
        business_category="Fabrica Industrial",
    )

    q_health = gen.generate_for_organization(health_org)
    q_mfg = gen.generate_for_organization(mfg_org)
    q_it = gen.generate_for_organization(it_org)
    q_mx = gen.generate_for_organization(mx_org)

    # All 15 categories covered when limit allows
    assert len({q.query_category for q in q_health}) == 15
    assert len({q.query_category for q in q_mfg}) == 15
    assert len({q.query_category for q in q_it}) == 15
    assert len({q.query_category for q in q_mx}) == 15

    # Industry isolation checks
    health_texts = " ".join(q.query_text for q in q_health)
    mfg_texts = " ".join(q.query_text for q in q_mfg)
    it_texts = " ".join(q.query_text for q in q_it)
    assert "HIPAA" in health_texts and "CNC" not in health_texts
    assert "ISO 9001" in mfg_texts and "HIPAA" not in mfg_texts and "SOC 2" not in mfg_texts
    assert "SOC 2" in it_texts and "HIPAA" not in it_texts and "CNC" not in it_texts

    # Domain-specific and exact-name checks
    assert any(q.query_text.startswith("site:cloudpulse.io") for q in q_it)
    assert any('"CloudPulse Software Systems"' in q.query_text for q in q_it)

    # Mexico bilingual (es + en) + Mexican registration terms
    mx_langs = {q.language for q in q_mx}
    assert mx_langs == {"es", "en"}
    assert any("RFC OR SIEM" in q.query_text for q in q_mx)
    assert all(q.country == "MX" and q.execution_status == "pending" for q in q_mx)

    # Configurable query limit & deduplication
    capped = gen.generate_for_organization(it_org, max_queries=5)
    assert len(capped) == 5
    assert [q.priority for q in capped] == sorted(q.priority for q in capped)
