"""Security regression checks for the optional OpenDirectories connector."""

from secrets import token_hex
from unittest.mock import Mock

import pytest

from packages.scrapers.us_enrichment.config.sources import get_enabled_sources
from packages.scrapers.us_enrichment.connectors.opendirectories_client import OpenDirectoriesClient
from packages.scrapers.us_enrichment.pipeline.ingestion import USIngestionPipeline


def test_legacy_us_sources_are_disabled_by_default():
    assert get_enabled_sources() == []


def test_legacy_pipeline_does_not_acquire_from_implicit_or_requested_sources():
    pipeline = USIngestionPipeline()
    with pytest.raises(PermissionError, match="No US acquisition sources"):
        pipeline.run(dry_run=True)
    with pytest.raises(PermissionError, match="not enabled"):
        pipeline.run(sources=["SEC_EDGAR"], dry_run=True)


def test_opendirectories_requires_configured_credential(monkeypatch):
    monkeypatch.delenv("OPENDIRECTORIES_API_KEY", raising=False)
    client = OpenDirectoriesClient()
    client.session.get = Mock()

    with pytest.raises(RuntimeError, match="credential is not configured"):
        client._get({"limit": "1"})

    client.session.get.assert_not_called()


def test_opendirectories_passes_runtime_secret_only_in_request(monkeypatch):
    key = token_hex(16)
    monkeypatch.setenv("OPENDIRECTORIES_API_KEY", key)
    monkeypatch.setattr("time.sleep", lambda _: None)
    client = OpenDirectoriesClient()
    response = Mock()
    response.json.return_value = [{"id": 1}]
    client.session.get = Mock(return_value=response)

    assert client._get({"limit": "1"}) == [{"id": 1}]
    assert "Authorization" not in client.session.headers
    assert "apikey" not in client.session.headers
    assert client.session.get.call_args.kwargs["headers"] == {
        "apikey": key,
        "Authorization": f"Bearer {key}",
    }
    assert client.session.get.call_args.kwargs["allow_redirects"] is False


def test_opendirectories_rejects_unexpected_response(monkeypatch):
    monkeypatch.setenv("OPENDIRECTORIES_API_KEY", token_hex(16))
    monkeypatch.setattr("time.sleep", lambda _: None)
    client = OpenDirectoriesClient()
    response = Mock()
    response.json.return_value = {"error": "bad shape"}
    client.session.get = Mock(return_value=response)

    with pytest.raises(ValueError, match="unexpected response shape"):
        client._get({"limit": "1"})
