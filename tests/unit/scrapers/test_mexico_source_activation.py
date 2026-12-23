from pathlib import Path
from types import SimpleNamespace
import hashlib
import json

import pytest
import yaml

from packages.scrapers.mexico.config.settings import settings
from packages.scrapers.mexico.config.sources import SourceConfig, SourceRegistry
from packages.scrapers.mexico.connectors.denue import DenueConnector
from packages.scrapers.mexico.connectors.siem import SiemConnector
from packages.scrapers.mexico.connectors import get_connector
from packages.scrapers.mexico.utils.http import HttpClient
from packages.scrapers.mexico import collect_osm


def test_catalog_contains_supplied_sources_but_enables_none():
    registry = SourceRegistry()
    assert settings.SOURCES_CONFIG_PATH == Path(__file__).resolve().parents[3] / "config" / "mexico_sources.yaml"
    assert len(registry.sources) == 13
    assert registry.get_enabled_sources() == {}
    assert registry.sources["rpc"].is_bulk_enabled is False


def test_connector_factory_rejects_disabled_and_restricted_sources():
    with pytest.raises(PermissionError, match="not enabled"):
        get_connector("denue")
    with pytest.raises(PermissionError, match="no approved acquisition adapter"):
        get_connector("rpc", SourceConfig(name="RPC", description="", enabled=True, type="directory"))


@pytest.mark.parametrize("key", ["rpc", "companydata", "banxico_sie", "zenodo_denue_duckdb"])
def test_catalog_only_or_prohibited_source_cannot_be_enabled(tmp_path, key):
    config_path = tmp_path / "sources.yaml"
    config_path.write_text(
        yaml.safe_dump(
            {
                "sources": {
                    key: {"enabled": True, "integration_status": "prohibited_bulk" if key == "rpc" else "catalog_only"}
                }
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="no approved acquisition adapter"):
        SourceRegistry(config_path)


def test_denue_bulk_requires_real_csv(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "RAW_DATA_DIR", tmp_path)
    connector = DenueConnector(SourceConfig(name="DENUE bulk", description="", enabled=True, type="file"))
    with pytest.raises(FileNotFoundError, match="No DENUE CSV"):
        connector.fetch(limit=1)


def test_denue_bulk_reads_only_configured_local_directory(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "RAW_DATA_DIR", tmp_path)
    (tmp_path / "unrelated_bulk.csv").write_text("clee,nombre\nWRONG,Unrelated\n", encoding="utf-8")
    denue_dir = tmp_path / "denue"
    denue_dir.mkdir()
    (denue_dir / "state.csv").write_text("clee,nom_estab\nRIGHT,Example\n", encoding="utf-8")
    connector = DenueConnector(SourceConfig(name="DENUE bulk", description="", enabled=True, type="file"))
    records = connector.fetch(limit=1)
    assert len(records) == 1
    assert records[0].source_record_id == "RIGHT"


def test_denue_limit_is_bounded(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "RAW_DATA_DIR", tmp_path)
    connector = DenueConnector(
        SourceConfig(
            name="DENUE bulk", description="", enabled=True, type="file", raw_config={"max_records_per_run": 2}
        )
    )
    with pytest.raises(ValueError, match="between 1 and 2"):
        connector.fetch(limit=3)


def test_denue_api_does_not_substitute_bulk_or_fixture(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "RAW_DATA_DIR", tmp_path)
    monkeypatch.setattr(settings, "DENUE_API_TOKEN", None)
    monkeypatch.delenv("DENUE_API_TOKEN", raising=False)
    denue_dir = tmp_path / "denue"
    denue_dir.mkdir()
    (denue_dir / "state.csv").write_text("clee,nom_estab\nA1,Example\n", encoding="utf-8")
    connector = DenueConnector(SourceConfig(name="DENUE API", description="", enabled=True, type="api"))
    with pytest.raises(ValueError, match="DENUE_API_TOKEN is not configured"):
        connector.fetch(limit=1)


def test_siem_requires_reviewed_direct_resource():
    connector = SiemConnector(SourceConfig(name="SIEM", description="", enabled=True, type="csv"))
    with pytest.raises(ValueError, match="reviewed direct CSV"):
        connector.fetch(limit=1)


def test_siem_reads_direct_csv_without_generating_records(monkeypatch):
    connector = SiemConnector(
        SourceConfig(
            name="SIEM",
            description="",
            enabled=True,
            type="csv",
            direct_resource_url="https://example.org/siem.csv",
        )
    )
    monkeypatch.setattr(
        connector.http_client,
        "get",
        lambda *args, **kwargs: SimpleNamespace(text="id_siem,razon_social\nA1,Example\n", is_redirect=False),
    )
    monkeypatch.setattr("packages.scrapers.mexico.connectors.siem.raw_storage.save_raw_text", lambda **kwargs: None)
    records = connector.fetch(limit=2)
    assert [record.source_record_id for record in records] == ["A1"]


def test_denue_path_token_is_redacted_from_logs():
    url = "https://www.inegi.org.mx/app/api/denue/v1/consulta/BuscarEntidad/todos/09/1/50/example-token"
    sanitized = HttpClient._sanitize_url(url)
    assert "example-token" not in sanitized
    assert sanitized.endswith("/***")


def test_osm_sample_preserves_provenance_and_excludes_contacts(tmp_path, monkeypatch):
    payload = {
        "elements": [
            {
                "type": "node",
                "id": 123,
                "lat": 19.42,
                "lon": -99.15,
                "tags": {"name": "Example Shop", "shop": "books", "phone": "sensitive", "email": "sensitive"},
            }
        ]
    }

    class FakeResponse:
        is_redirect = False

        def raise_for_status(self):
            return None

        def iter_content(self, chunk_size):
            yield json.dumps(payload).encode("utf-8")

        def close(self):
            return None

    monkeypatch.setattr(collect_osm.requests, "post", lambda *args, **kwargs: FakeResponse())
    data_path, manifest_path, count = collect_osm.collect((19.4, -99.17, 19.44, -99.13), 10, tmp_path)
    assert count == 1
    data = data_path.read_text(encoding="utf-8")
    assert "Example Shop" in data
    assert "sensitive" not in data
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["record_count"] == 1
    assert manifest["sha256"] == hashlib.sha256(data_path.read_bytes()).hexdigest()


def test_osm_server_error_does_not_create_data(tmp_path, monkeypatch):
    class FakeResponse:
        is_redirect = False

        def raise_for_status(self):
            return None

        def iter_content(self, chunk_size):
            yield b"<html>Overpass unavailable</html>"

        def close(self):
            return None

    monkeypatch.setattr(collect_osm.requests, "post", lambda *args, **kwargs: FakeResponse())
    with pytest.raises(ValueError, match="non-JSON"):
        collect_osm.collect((19.4, -99.17, 19.44, -99.13), 10, tmp_path)
    assert not list(tmp_path.iterdir())
