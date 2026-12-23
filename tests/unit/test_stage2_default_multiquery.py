"""Tests for Task 1: Default multi-query Stage 2 path & Google redirect domain normalization."""

from __future__ import annotations

import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker

from packages.agents.stage_1_discovery.bootstrap import sync_builtin_stage1_sources
from packages.agents.stage_1_discovery.google_maps.connector import GOOGLE_MAPS_SOURCE_KEY
from packages.agents.stage_2_enrichment.input_loader import (
    Stage2OrganizationInputLoader,
    _extract_verified_domain,
)
from packages.agents.stage_2_enrichment.pipeline import Stage2BatchSummary, Stage2EnrichmentService
from packages.agents.stage_2_enrichment.query_generator import DynamicSearXNGQueryGenerator
from packages.core.config import PlatformSettings
from packages.database.base import Base
from packages.database.domains import ALL_DOMAINS
from packages.database.models import (
    GoogleMapsDiscoveredBusiness,
    GoogleMapsGeoTile,
    GoogleMapsScrapeTask,
    RawObservation,
    SourceDefinition,
)
from packages.workflows.activities import stage_activities
from packages.workflows.contracts import StageExecutionInput, StageName


@pytest.fixture()
def sqlite_session() -> Iterator[Session]:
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


@pytest.mark.parametrize(
    ("metadata_in", "expected_call"),
    [
        ({}, "multi_query"),
        ({"enable_multi_query": None}, "multi_query"),
        ({"enable_multi_query": True}, "multi_query"),
        ({"enable_multi_query": False}, "legacy"),
    ],
)
async def test_stage2_activity_default_and_explicit_routing(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    metadata_in: dict[str, object],
    expected_call: str,
) -> None:
    calls: list[str] = []

    async def _fake_multi(self, session, **kwargs):  # type: ignore[no-untyped-def]
        calls.append("multi_query")
        return Stage2BatchSummary(
            run_id=kwargs["run_id"],
            extraction_version="2.0.0",
            observations_targeted=0,
            enriched_count=0,
            blocked_or_unverified_count=0,
            failed_count=0,
            llm_used_count=0,
        )

    async def _fake_legacy(self, session, **kwargs):  # type: ignore[no-untyped-def]
        calls.append("legacy")
        return Stage2BatchSummary(
            run_id=kwargs["run_id"],
            extraction_version="2.0.0",
            observations_targeted=0,
            enriched_count=0,
            blocked_or_unverified_count=0,
            failed_count=0,
            llm_used_count=0,
        )

    @contextmanager
    def _fake_scope(_settings):  # type: ignore[no-untyped-def]
        yield None

    monkeypatch.setattr(Stage2EnrichmentService, "enrich_pending_organizations", _fake_multi)
    monkeypatch.setattr(Stage2EnrichmentService, "enrich_pending_observations", _fake_legacy)
    monkeypatch.setattr("packages.database.session.session_scope", _fake_scope)
    monkeypatch.setattr(stage_activities, "heartbeat_progress", lambda *a, **kw: None)
    monkeypatch.setattr(
        "packages.core.config.get_settings",
        lambda: PlatformSettings(environment="development", ollama_enabled=False, _env_file=None),
    )

    payload = StageExecutionInput(
        run_id="run-route-test",
        stage=StageName.STAGE_2_ENRICHMENT.value,
        dry_run=False,
        metadata={"staging_root_override": str(tmp_path), **metadata_in},
    )
    res = await stage_activities.run_stage_2_enrichment_activity(payload)
    assert res.status == "completed"
    assert calls == [expected_call]


def test_input_loader_unwraps_google_redirects_and_rejects_unsafe_urls() -> None:
    assert _extract_verified_domain("https://www.lfiinc.com/about") == "lfiinc.com"
    assert (
        _extract_verified_domain("/url?q=http://www.lfiinc.com/&opi=79508299&sa=U&ved=abc")
        == "lfiinc.com"
    )
    assert (
        _extract_verified_domain("https://www.google.com/url?q=https://tricosf.com/&sa=U")
        == "tricosf.com"
    )
    # Social/directory domains and subdomains must be rejected
    assert _extract_verified_domain("https://es.tiktok.com/@lurase") is None
    assert _extract_verified_domain("/url?q=https://www.facebook.com/company/x&sa=U") is None
    # Unsafe / SSRF / invalid URLs must be rejected
    assert _extract_verified_domain("http://127.0.0.1:8080/admin") is None
    assert _extract_verified_domain("http://169.254.169.254/latest/meta-data") is None
    assert _extract_verified_domain("javascript:alert(1)") is None
    assert _extract_verified_domain("") is None
    assert _extract_verified_domain(None) is None


def test_domain_specific_query_templates_receive_unwrapped_verified_domain(
    sqlite_session: Session,
) -> None:
    sync_builtin_stage1_sources(sqlite_session, approved_policy=True)
    src = sqlite_session.scalar(
        select(SourceDefinition).where(SourceDefinition.source_key == GOOGLE_MAPS_SOURCE_KEY)
    )
    assert src is not None

    tile = GoogleMapsGeoTile(
        tile_id="US-RI-R0",
        country_code="US",
        state_code="RI",
        state_name="Rhode Island",
        row_idx=0,
        col_idx=0,
        min_lat=41.2,
        max_lat=42.0,
        min_lon=-71.9,
        max_lon=-71.1,
        center_lat=41.6,
        center_lon=-71.5,
        radius_km=40.0,
        overlap_km=5.0,
        boundary_method="polygon_grid",
    )
    sqlite_session.add(tile)
    sqlite_session.flush()

    task = GoogleMapsScrapeTask(
        run_id="r-redir-1",
        task_key="US:RI:CAT001:SUB001:t0",
        source_id=src.id,
        geo_tile_uuid=tile.id,
        country_code="US",
        state_code="RI",
        state_name="Rhode Island",
        category_id="CAT001",
        category_name="Manufacturing",
        subcategory_id="SUB001",
        subcategory_name="Manufacturer",
        tile_id=tile.tile_id,
        search_query="manufacturer",
        search_language="en",
        status="completed",
    )
    sqlite_session.add(task)
    sqlite_session.flush()

    obs = RawObservation(
        source_id=src.id,
        source_key=GOOGLE_MAPS_SOURCE_KEY,
        source_channel="google_maps",
        run_id="r-redir-1",
        external_record_id="gmap-redir-1",
        country_code="US",
        state_code="RI",
        payload_sha256=uuid.uuid4().hex + uuid.uuid4().hex,
        payload_json={"extracted": {"business_name": "LFI inc."}},
    )
    sqlite_session.add(obs)
    sqlite_session.flush()

    biz_valid = GoogleMapsDiscoveredBusiness(
        raw_observation_id=obs.id,
        task_id=task.id,
        source_id=src.id,
        run_id="r-redir-1",
        country_code="US",
        state_code="RI",
        state_name="Rhode Island",
        category_id="CAT001",
        category_name="Manufacturing",
        subcategory_id="SUB001",
        subcategory_name="Manufacturer",
        tile_id=tile.tile_id,
        place_id="place-lfi",
        business_name="LFI inc.",
        primary_category="Manufacturer",
        city="Providence",
        website="/url?q=http://www.lfiinc.com/&opi=79508299&sa=U",
    )
    biz_unsafe = GoogleMapsDiscoveredBusiness(
        raw_observation_id=obs.id,
        task_id=task.id,
        source_id=src.id,
        run_id="r-redir-1",
        country_code="US",
        state_code="RI",
        state_name="Rhode Island",
        category_id="CAT001",
        category_name="Manufacturing",
        subcategory_id="SUB001",
        subcategory_name="Manufacturer",
        tile_id=tile.tile_id,
        place_id="place-unsafe",
        business_name="Unsafe Local Org",
        primary_category="Manufacturer",
        city="Providence",
        website="http://127.0.0.1:9000/internal",
    )
    sqlite_session.add_all([biz_valid, biz_unsafe])
    sqlite_session.flush()

    loaded = Stage2OrganizationInputLoader(sqlite_session).load_batch(batch_size=10)
    by_name = {o.company_name: o for o in loaded}
    assert by_name["LFI inc."].verified_domain == "lfiinc.com"
    assert by_name["Unsafe Local Org"].verified_domain is None

    gen = DynamicSearXNGQueryGenerator(max_queries_per_org=25)
    q_valid = gen.generate_for_organization(by_name["LFI inc."])
    q_unsafe = gen.generate_for_organization(by_name["Unsafe Local Org"])
    assert any("site:lfiinc.com" in q.query_text for q in q_valid)
    assert not any(q.query_text.startswith("site:") for q in q_unsafe)
