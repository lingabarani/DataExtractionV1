"""Phase 8 unit, policy, isolation, checkpoint, and future-source tests."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

import httpx
import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker

from packages.agents.stage_1_discovery.base_connector import (
    BaseDiscoveryConnector,
    CollectionMode,
    ConnectorMetadata,
    DiscoveryPageResult,
    DiscoverySearchQuery,
    GeoSearchArea,
    RawListingRecord,
    SourceChannel,
    validate_public_https_url,
)
from packages.agents.stage_1_discovery.bootstrap import (
    register_builtin_stage1_connectors,
    sync_builtin_stage1_sources,
)
from packages.agents.stage_1_discovery.google_maps.checkpoint import (
    execute_google_maps_collection,
)
from packages.agents.stage_1_discovery.google_maps.connector import (
    GOOGLE_MAPS_SOURCE_KEY,
    GoogleMapsConnector,
)
from packages.agents.stage_1_discovery.google_maps.storage import GoogleMapsRawStore
from packages.agents.stage_1_discovery.monitoring import Stage1MonitoringService
from packages.agents.stage_1_discovery.open_directories.checkpoint import (
    execute_open_directory_collection,
)
from packages.agents.stage_1_discovery.open_directories.connectors import (
    INEGI_DENUE_SOURCE_KEY,
    SEC_EDGAR_SOURCE_KEY,
)
from packages.agents.stage_1_discovery.open_directories.storage import OpenDirectoryRawStore
from packages.agents.stage_1_discovery.source_registry import (
    SourcePolicyValidator,
    SourceRegistryService,
)
from packages.core.config import PlatformSettings
from packages.core.exceptions import (
    BlockedAccessError,
    ConnectorError,
    RateLimitError,
    SourcePolicyError,
    SSRFSecurityError,
)
from packages.database.base import Base
from packages.database.domains import ALL_DOMAINS
from packages.database.models import CollectionCheckpoint, RawObservation


@pytest.fixture()
def sqlite_session() -> Iterator[Session]:
    """In-memory SQLite session translating Postgres schemas cleanly for Stage 1 unit tests."""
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


def _test_settings(**overrides: object) -> PlatformSettings:
    defaults: dict[str, object] = {
        "environment": "development",
        "google_maps_collection_mode": "fixture",
        "google_maps_api_key": "",
        "sec_edgar_user_agent": "DataExtractionB2B admin@example.com",
        "denue_api_token": "",
        "_env_file": None,
    }
    defaults.update(overrides)
    return PlatformSettings(**defaults)  # type: ignore[arg-type]


def test_banned_osm_and_overpass_sources_rejected() -> None:
    registry = SourceRegistryService()
    banned_meta = ConnectorMetadata(
        source_key="osm_businesses_us",
        display_name="OpenStreetMap Mirror",
        channel=SourceChannel.OPEN_DIRECTORY.value,
        connector_class="example.OsmConnector",
        country_scope=("US",),
        base_url="https://overpass-api.de/api/interpreter",
    )

    class _Dummy(BaseDiscoveryConnector):
        async def validate_access(self, query: DiscoverySearchQuery, *, settings: PlatformSettings) -> None:
            return None

        async def fetch_page(self, query: DiscoverySearchQuery, *, settings: PlatformSettings) -> DiscoveryPageResult:
            return DiscoveryPageResult(records=[], raw_response_payload={})

    with pytest.raises(SourcePolicyError, match="OpenStreetMap"):
        registry.register_connector(banned_meta, lambda: _Dummy(banned_meta))

    with pytest.raises(SourcePolicyError, match="OpenStreetMap"):
        SourcePolicyValidator.validate(
            None,
            None,
            mode=CollectionMode.FIXTURE,
            settings=_test_settings(),
            source_key_hint="osm_overpass",
        )


def test_ssrf_guard_blocks_private_and_loopback_urls() -> None:
    with pytest.raises(SSRFSecurityError):
        validate_public_https_url("http://127.0.0.1:8000/api")
    with pytest.raises(SSRFSecurityError):
        validate_public_https_url("http://169.254.169.254/latest/meta-data")
    with pytest.raises(SSRFSecurityError):
        validate_public_https_url("file:///etc/passwd")
    assert validate_public_https_url("https://data.sec.gov/submissions/") == "https://data.sec.gov/submissions/"


def test_policy_gates_block_unapproved_country_and_unauthorized_live(sqlite_session: Session) -> None:
    registry = register_builtin_stage1_connectors(SourceRegistryService())
    sync_builtin_stage1_sources(
        sqlite_session,
        registry=registry,
        approved_policy=False,
        allow_live_collection=False,
    )
    settings = _test_settings()

    with pytest.raises(SourcePolicyError, match="approved active SourcePolicy"):
        registry.authorize_execution(
            sqlite_session,
            GOOGLE_MAPS_SOURCE_KEY,
            mode=CollectionMode.FIXTURE,
            country_code="US",
            settings=settings,
        )

    # Approve policy but keep allow_live_collection=False
    registry.sync_to_database(
        sqlite_session,
        GOOGLE_MAPS_SOURCE_KEY,
        enabled=True,
        approved_policy=True,
        approved_by="qa",
        allow_live_collection=False,
    )

    with pytest.raises(SourcePolicyError, match="not permitted"):
        registry.authorize_execution(
            sqlite_session,
            GOOGLE_MAPS_SOURCE_KEY,
            mode=CollectionMode.FIXTURE,
            country_code="DE",
            settings=settings,
        )

    with pytest.raises(SourcePolicyError, match="Live collection is blocked"):
        registry.authorize_execution(
            sqlite_session,
            GOOGLE_MAPS_SOURCE_KEY,
            mode=CollectionMode.SEARCH_RPC,
            country_code="US",
            settings=settings,
        )


async def test_google_maps_filters_geo_incremental_and_search_rpc_http() -> None:
    from packages.agents.stage_1_discovery.google_maps.fixtures import (
        build_rpc_place_entry,
        build_rpc_response_text,
    )

    connector = GoogleMapsConnector()
    settings = _test_settings()

    # Geo radius filter around Monterrey, MX picks up Regio Automatizacion only
    geo_res = await connector.fetch_page(
        DiscoverySearchQuery(
            area=GeoSearchArea(
                country_code="MX",
                latitude=25.67,
                longitude=-100.31,
                radius_km=10.0,
            ),
            mode=CollectionMode.FIXTURE,
        ),
        settings=settings,
    )
    assert len(geo_res.records) == 1
    assert geo_res.records[0].external_record_id == "gmaps_mx_nle_006"

    # Incremental filter selects only updates on/after 2026-12-06
    inc_res = await connector.fetch_page(
        DiscoverySearchQuery(
            area=GeoSearchArea(country_code="MX"),
            since_timestamp=datetime(2026, 12, 6, 0, 0, tzinfo=timezone.utc),
            mode=CollectionMode.FIXTURE,
        ),
        settings=settings,
    )
    assert {r.external_record_id for r in inc_res.records} == {
        "gmaps_mx_nle_006",
        "gmaps_mx_jal_007",
    }

    # Verify legacy official Places API LIVE_API mode is blocked
    with pytest.raises(SourcePolicyError, match="Official Google Places API mode"):
        await connector.fetch_page(
            DiscoverySearchQuery(keyword="x", mode=CollectionMode.LIVE_API),
            settings=settings,
        )

    # search_rpc mode via MockTransport (200 XSSI RPC OK, 403/sorry Block, 429 Rate Limit, Timeout)
    captured_requests: list[httpx.Request] = []
    rpc_text = build_rpc_response_text(
        [
            build_rpc_place_entry(
                name="Authorized RPC Co",
                ftid="0x8644b599a0cc032f:0x3e7",
                place_id="ChIJTest123",
                street_address="100 Main St, Austin, TX",
                latitude=30.26,
                longitude=-97.74,
                website="https://rpcplaces.example.com",
                phone="(512) 555-0100",
                phone_e164="+15125550100",
                categories=["Software"],
                rating=4.9,
                review_count=25,
            )
        ]
    )

    def _ok_handler(req: httpx.Request) -> httpx.Response:
        captured_requests.append(req)
        return httpx.Response(200, text=rpc_text)

    live_conn = GoogleMapsConnector(http_transport=httpx.MockTransport(_ok_handler))
    rpc_settings = _test_settings(
        google_maps_collection_mode="search_rpc",
        google_maps_search_hl="en",
        google_maps_search_gl="us",
    )
    live_page = await live_conn.fetch_page(
        DiscoverySearchQuery(
            keyword="Software",
            area=GeoSearchArea(
                country_code="US",
                state_code="TX",
                city="Austin",
                latitude=30.26,
                longitude=-97.74,
                radius_km=5.0,
            ),
            mode=CollectionMode.SEARCH_RPC,
        ),
        settings=rpc_settings,
    )
    assert len(live_page.records) == 1
    assert live_page.records[0].extracted_fields["business_name"] == "Authorized RPC Co"
    assert live_page.records[0].extracted_fields["cid"] == "999"
    assert live_page.records[0].extracted_fields["business_status"] is None
    assert len(captured_requests) == 1
    req = captured_requests[0]
    assert req.url.host == "www.google.com"
    assert req.url.path == "/search"
    assert req.url.params["tbm"] == "map"
    assert "!4m8!1m3!" in req.url.params["pb"]
    assert "x-goog-api-key" not in {k.lower() for k in req.headers.keys()}

    # 403 / 302 redirect to sorry/index / recaptcha block raises BlockedAccessError immediately
    for resp in (
        httpx.Response(403, text="Forbidden"),
        httpx.Response(302, headers={"Location": "https://www.google.com/sorry/index?continue=x"}),
        httpx.Response(200, text="Our systems have detected unusual traffic from your network"),
    ):
        blocked_conn = GoogleMapsConnector(
            http_transport=httpx.MockTransport(lambda _r, r=resp: r)
        )
        with pytest.raises(BlockedAccessError):
            await blocked_conn.fetch_page(
                DiscoverySearchQuery(keyword="x", mode=CollectionMode.SEARCH_RPC),
                settings=rpc_settings,
            )

    rl_conn = GoogleMapsConnector(
        http_transport=httpx.MockTransport(lambda _r: httpx.Response(429, text="Too many"))
    )
    with pytest.raises(RateLimitError):
        await rl_conn.fetch_page(
            DiscoverySearchQuery(keyword="x", mode=CollectionMode.SEARCH_RPC),
            settings=rpc_settings,
        )

    def _timeout_handler(_req: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out")

    to_conn = GoogleMapsConnector(http_transport=httpx.MockTransport(_timeout_handler))
    with pytest.raises(ConnectorError, match="timeout"):
        await to_conn.fetch_page(
            DiscoverySearchQuery(keyword="x", mode=CollectionMode.SEARCH_RPC),
            settings=rpc_settings,
        )


async def test_google_maps_pagination_checkpoint_resume_and_dedupe(
    sqlite_session: Session,
    tmp_path: Path,
) -> None:
    registry = register_builtin_stage1_connectors(SourceRegistryService())
    sync_builtin_stage1_sources(sqlite_session, registry=registry, approved_policy=True)
    sqlite_session.commit()
    raw_store = GoogleMapsRawStore(raw_root=tmp_path)
    settings = _test_settings()

    # Slice 1: fetch 1 page of size 2 out of 4 unique US fixture records -> checkpoint stays running
    first_slice = await execute_google_maps_collection(
        sqlite_session,
        registry=registry,
        query=DiscoverySearchQuery(
            area=GeoSearchArea(country_code="US", tile_id="tile-us-01"),
            page_size=2,
            max_pages=1,
            mode=CollectionMode.FIXTURE,
            run_id="gmaps-run-1",
        ),
        settings=settings,
        raw_store=raw_store,
    )
    assert first_slice.pages_fetched == 1
    assert first_slice.records_inserted == 2
    assert first_slice.completed is False
    assert first_slice.resume_cursor == "offset:2"
    assert (tmp_path / "google_maps").exists()
    assert not (tmp_path / "open_directories").exists()

    # Slice 2: resume seamlessly from saved DB checkpoint without explicit cursor_token
    second_slice = await execute_google_maps_collection(
        sqlite_session,
        registry=registry,
        query=DiscoverySearchQuery(
            area=GeoSearchArea(country_code="US", tile_id="tile-us-01"),
            page_size=2,
            max_pages=5,
            mode=CollectionMode.FIXTURE,
            run_id="gmaps-run-2",
        ),
        settings=settings,
        raw_store=raw_store,
    )
    assert second_slice.completed is True
    assert second_slice.records_inserted == 2
    assert second_slice.resume_cursor is None

    # Re-running complete range triggers source-specific dedupe (0 new inserts)
    rerun = await execute_google_maps_collection(
        sqlite_session,
        registry=registry,
        query=DiscoverySearchQuery(
            area=GeoSearchArea(country_code="US", tile_id="tile-us-01"),
            page_size=10,
            max_pages=1,
            mode=CollectionMode.FIXTURE,
            run_id="gmaps-run-3",
        ),
        settings=settings,
        raw_store=raw_store,
    )
    assert rerun.records_inserted == 0
    assert rerun.duplicates_skipped == 4


async def test_open_directories_framework_isolation_and_failure_resilience(
    sqlite_session: Session,
    tmp_path: Path,
) -> None:
    registry = register_builtin_stage1_connectors(SourceRegistryService())
    sync_builtin_stage1_sources(sqlite_session, registry=registry, approved_policy=True)
    sqlite_session.commit()
    settings = _test_settings()

    gmaps_store = GoogleMapsRawStore(raw_root=tmp_path)
    od_store = OpenDirectoryRawStore(raw_root=tmp_path)

    # 1. Google Maps attempts unauthorized search_rpc collection -> fails and marks checkpoint/DLQ failed
    with pytest.raises(SourcePolicyError):
        await execute_google_maps_collection(
            sqlite_session,
            registry=registry,
            query=DiscoverySearchQuery(
                area=GeoSearchArea(country_code="US"),
                mode=CollectionMode.SEARCH_RPC,
                run_id="gmaps-fail-01",
            ),
            settings=settings,
            raw_store=gmaps_store,
        )

    # 2. Simulate an unexpected connector failure during Google Maps collection to verify DLQ isolation
    class _FailingGmaps(GoogleMapsConnector):
        async def fetch_page(self, query: DiscoverySearchQuery, *, settings: PlatformSettings) -> DiscoveryPageResult:
            raise RuntimeError("Simulated Google Maps network drop")

    registry.register_connector(
        GoogleMapsConnector().metadata,
        lambda: _FailingGmaps(),
        overwrite=True,
    )
    with pytest.raises(RuntimeError, match="Simulated Google Maps"):
        await execute_google_maps_collection(
            sqlite_session,
            registry=registry,
            query=DiscoverySearchQuery(
                area=GeoSearchArea(country_code="US"),
                mode=CollectionMode.FIXTURE,
                run_id="gmaps-fail-02",
            ),
            settings=settings,
            raw_store=gmaps_store,
        )

    # 3. Open Directory sources (US SEC EDGAR + MX INEGI DENUE) execute completely unaffected
    sec_summary = await execute_open_directory_collection(
        sqlite_session,
        registry=registry,
        source_key=SEC_EDGAR_SOURCE_KEY,
        query=DiscoverySearchQuery(
            area=GeoSearchArea(country_code="US"),
            page_size=2,
            max_pages=5,
            mode=CollectionMode.FIXTURE,
            run_id="od-sec-01",
        ),
        settings=settings,
        raw_store=od_store,
    )
    denue_summary = await execute_open_directory_collection(
        sqlite_session,
        registry=registry,
        source_key=INEGI_DENUE_SOURCE_KEY,
        query=DiscoverySearchQuery(
            area=GeoSearchArea(country_code="MX"),
            page_size=2,
            max_pages=5,
            mode=CollectionMode.FIXTURE,
            run_id="od-denue-01",
        ),
        settings=settings,
        raw_store=od_store,
    )
    assert sec_summary.completed is True
    assert sec_summary.records_inserted == 4
    assert denue_summary.completed is True
    assert denue_summary.records_inserted == 2
    assert (tmp_path / "open_directories" / SEC_EDGAR_SOURCE_KEY / "od-sec-01").exists()
    assert (tmp_path / "open_directories" / INEGI_DENUE_SOURCE_KEY / "od-denue-01").exists()

    # Verify independent monitoring per channel
    reports = Stage1MonitoringService(sqlite_session).get_all_channel_reports()
    gm_report = reports[SourceChannel.GOOGLE_MAPS.value]
    od_report = reports[SourceChannel.OPEN_DIRECTORY.value]
    assert gm_report.checkpoints_failed == 1
    assert gm_report.dead_letter_pending == 1
    assert od_report.checkpoints_failed == 0
    assert od_report.checkpoints_completed == 2
    assert od_report.dead_letter_pending == 0
    assert od_report.raw_observations_count == 6


async def test_future_connector_registration_without_rewriting_existing_sources(
    sqlite_session: Session,
    tmp_path: Path,
) -> None:
    registry = register_builtin_stage1_connectors(SourceRegistryService())
    sync_builtin_stage1_sources(sqlite_session, registry=registry, approved_policy=True)

    future_meta = ConnectorMetadata(
        source_key="tx_sos_future_portal",
        display_name="Texas Secretary of State Open Data (Future)",
        channel=SourceChannel.OPEN_DIRECTORY.value,
        connector_class="tests.future.TexasSosConnector",
        country_scope=("US",),
        base_url="https://data.texas.gov/resource/entities.json",
        auth_mode="none",
        rate_limit_rps=3.0,
        license_name="Texas Open Data License",
        attribution_text="Texas Open Data Portal",
    )

    class FutureTexasConnector(BaseDiscoveryConnector):
        async def validate_access(self, query: DiscoverySearchQuery, *, settings: PlatformSettings) -> None:
            return None

        async def fetch_page(self, query: DiscoverySearchQuery, *, settings: PlatformSettings) -> DiscoveryPageResult:
            record = RawListingRecord(
                external_record_id="TX-FILE-77701",
                source_key=future_meta.source_key,
                source_channel=SourceChannel.OPEN_DIRECTORY.value,
                country_code="US",
                state_code="TX",
                raw_payload={"file_number": "77701", "entity_name": "Alamo Robotics LLC"},
                extracted_fields={"business_name": "Alamo Robotics LLC", "state": "TX"},
            )
            return DiscoveryPageResult(
                records=[record],
                raw_response_payload={"entities": [record.raw_payload]},
                page_number=1,
                has_more=False,
            )

    registry.register_connector(future_meta, lambda: FutureTexasConnector(future_meta))
    registry.sync_to_database(
        sqlite_session,
        future_meta.source_key,
        enabled=True,
        approved_policy=True,
        approved_by="future-test",
    )

    od_store = OpenDirectoryRawStore(raw_root=tmp_path)
    summary = await execute_open_directory_collection(
        sqlite_session,
        registry=registry,
        source_key=future_meta.source_key,
        query=DiscoverySearchQuery(
            area=GeoSearchArea(country_code="US", state_code="TX"),
            mode=CollectionMode.FIXTURE,
            run_id="future-tx-01",
        ),
        settings=_test_settings(),
        raw_store=od_store,
    )
    assert summary.completed is True
    assert summary.records_inserted == 1

    rows = sqlite_session.scalars(
        select(RawObservation).where(RawObservation.source_key == "tx_sos_future_portal")
    ).all()
    assert len(rows) == 1
    assert rows[0].external_record_id == "TX-FILE-77701"

    # Also ensure checkpoints remain cleanly isolated by source_key
    cps = sqlite_session.scalars(
        select(CollectionCheckpoint).where(CollectionCheckpoint.source_key == "tx_sos_future_portal")
    ).all()
    assert len(cps) == 1
