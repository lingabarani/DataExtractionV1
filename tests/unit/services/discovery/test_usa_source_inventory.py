"""The requested USA source inventory must stay inactive without rights approval."""

from dataextraction_discovery.adapters.connectors.registry import USA_OPEN_SOURCES, get_usa_source
from dataextraction_discovery.domain.policies import authorize_collection
from dataextraction_discovery.domain.source_models import CollectionIntent


def test_all_requested_sources_are_inventory_only():
    assert {source.source_id for source in USA_OPEN_SOURCES} == {f"SRC-US-{number:03d}" for number in range(1, 21)}
    assert all(
        source.country == "US" and not source.enabled and source.approval_reference is None
        for source in USA_OPEN_SOURCES
    )
    assert get_usa_source("SRC-US-017").name == "Federal Election Commission"
    assert get_usa_source("SRC-US-999") is None


def test_inventory_does_not_authorize_collection():
    from datetime import datetime, timezone

    now = datetime(2026, 12, 14, tzinfo=timezone.utc)
    intent = CollectionIntent(
        source_id="SRC-US-002",
        policy_version="v1",
        jurisdiction="US",
        method="api",
        fields=frozenset({"business_name"}),
        requested_at=now,
        estimated_requests=1,
        estimated_bytes=0,
        concurrency=1,
    )

    assert get_usa_source(intent.source_id) is not None
    assert authorize_collection(intent, None, as_of=now).reason == "source_unknown"
