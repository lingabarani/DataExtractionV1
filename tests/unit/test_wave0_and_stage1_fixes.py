"""Unit regression tests for Wave 0 (S1-02, S1-03) and Stage 1 (S1-07, S1-08) fixes."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
from fastapi import HTTPException

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_s1_02_synthetic_generators_blocked_outside_test_mode(monkeypatch) -> None:
    monkeypatch.delenv("DATAEXTRACTION_ALLOW_TEST_FIXTURES", raising=False)

    from packages.scrapers.mexico.connectors.mexico_directory_data import generate_directory_dataset

    with pytest.raises(RuntimeError, match="disabled outside test mode"):
        generate_directory_dataset("sat", 1)

    from packages.scrapers.us_enrichment.pipeline import enhanced_person_enrichment as epe

    with pytest.raises(RuntimeError, match="synthetic executive data"):
        epe.EnhancedUSPersonEnrichmentEngine()

    from packages.domain.mdm_golden_record_service import MDMGoldenRecordService

    svc = MDMGoldenRecordService()
    assert svc.derive_domain("Acme Corp") == ""
    assert svc.derive_domain("Acme Corp", "acme.com") == "acme.com"


def test_s1_03_suppressor_fails_closed_on_db_error() -> None:
    from packages.scrapers.google_maps.deep_place_writer import Suppressor

    class BrokenConn:
        def cursor(self):
            raise ConnectionError("db unreachable")

        def rollback(self):
            pass

    with pytest.raises(RuntimeError, match="Fail-closed suppression check"):
        Suppressor.load(BrokenConn())


def test_s1_03_review_scraper_requires_salt_in_hash_mode(monkeypatch) -> None:
    monkeypatch.delenv("REVIEWER_HASH_SALT", raising=False)
    monkeypatch.delenv("SECRETS_MASTER_KEY", raising=False)
    monkeypatch.setenv("REVIEWER_NAME_MODE", "hash")

    from packages.scrapers.google_maps.reviews.scraper import GoogleMapsReviewScraper

    with pytest.raises(RuntimeError, match="REVIEWER_HASH_SALT"):
        GoogleMapsReviewScraper()


def test_s1_03_sam_gov_no_key_leak_or_blind_verified() -> None:
    src = (REPO_ROOT / "packages" / "scrapers" / "federal" / "fetch_sam_gov.py").read_text(encoding="utf-8")
    assert "sam_api_key[:20]" not in src
    assert 'pre_verified_status="VERIFIED"' not in src


def test_s1_03_discovery_router_ownership_guard() -> None:
    from packages.api.routers.discovery_router import _enforce_search_ownership

    class FakeUser:
        def __init__(self, email: str, is_admin: bool = False):
            self.email = email
            self.is_admin = is_admin

    with pytest.raises(HTTPException) as exc_info:
        _enforce_search_ownership({"user": "alice@example.com"}, None, FakeUser("bob@example.com"))
    assert exc_info.value.status_code == 403

    # Owner and admin are allowed
    _enforce_search_ownership({"user": "alice@example.com"}, None, FakeUser("alice@example.com"))
    _enforce_search_ownership({"user": "alice@example.com"}, None, FakeUser("admin@example.com", is_admin=True))


def test_s1_07_source_registry_osm_aliases() -> None:
    from packages.infrastructure.source_registry import resolve_source_id

    assert resolve_source_id("osm") == "OSM_OVERPASS"
    assert resolve_source_id("open_map") == "OSM_OVERPASS"
    assert resolve_source_id("openstreetmap") == "OSM_OVERPASS"


def test_s1_08_raw_observation_contract_schema() -> None:
    schema_path = REPO_ROOT / "contracts" / "records" / "raw_observation.json"
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    required = set(schema["required"])
    expected = {
        "schema_version",
        "tenant_id",
        "source_id",
        "external_id",
        "content_hash",
        "artifact_ref",
        "source_policy_version",
        "collected_at",
        "raw_payload",
    }
    assert expected.issubset(required)
