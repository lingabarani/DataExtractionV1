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


def test_raw_observation_builder_and_validator() -> None:
    from packages.infrastructure.raw_observation import build_raw_observation, validate_raw_observation

    obs = build_raw_observation(
        source_id="FDIC",
        external_id="CERT-1234",
        raw_payload={"name": "Example Bank", "cert": "1234"},
        artifact_ref="s3://dataextraction-raw/fdic/cert-1234.parquet",
        tenant_id="tenant-alpha",
        entity_type="company",
        run_id="run-001",
    )
    validate_raw_observation(obs)
    assert obs["schema_version"] == "1.0.0"
    assert len(obs["content_hash"]) == 64

    bad = dict(obs)
    bad["content_hash"] = "not-a-sha256"
    with pytest.raises(ValueError, match="Invalid SHA-256"):
        validate_raw_observation(bad)


def test_config_manager_exposes_all_8_temporal_queues() -> None:
    from packages.infrastructure.config_manager import config_manager

    queues = config_manager.get_temporal_queues()
    assert len(queues) == 8
    assert queues["email_enrichment"] == "email-enrichment-queue"
    assert queues["website_intelligence"] == "website-intelligence-queue"


def test_log_redaction_scrubs_pii_and_secrets() -> None:
    from packages.infrastructure.log_redaction import redact_pii

    sample = "Contact alice@example.com or +1-415-555-0199 or +52 55 1234 5678 token=sk-1234567890abcdefghij"
    out = redact_pii(sample)
    assert "alice@example.com" not in out
    assert "555-0199" not in out
    assert "1234 5678" not in out
    assert "[PII_REDACTED]" in out


def test_dlq_stats_uses_total_without_key_error(monkeypatch) -> None:
    from packages.infrastructure import dead_letter_queue as dlq

    monkeypatch.setattr(
        dlq,
        "get_dead_letter_stats",
        lambda _conn: {
            "total": 3,
            "pending": 2,
            "resolved": 1,
            "discarded": 0,
            "by_source": [{"source": "FDIC", "total": 3, "pending": 2, "resolved": 1, "discarded": 0}],
        },
    )
    stats = dlq.get_dlq_stats(conn=object())
    assert stats["total_records"] == 3
    assert stats["sources"] == {"FDIC": 3}


def test_gmaps_orchestrator_references_p0_ledger_and_block_halt() -> None:
    src = (
        REPO_ROOT
        / "packages"
        / "scrapers"
        / "google_maps"
        / "src"
        / "gmaps_scraper"
        / "orchestrator.py"
    ).read_text(encoding="utf-8")
    assert "gmaps_p0_ledger.record_search_page" in src
    assert "gmaps_p0_ledger.reserve_business" in src
    assert "_is_blocked_response(resp)" in src


def test_osm_workflow_no_8char_child_id_truncation() -> None:
    src = (REPO_ROOT / "packages" / "temporal" / "workflows" / "osm_state_workflow.py").read_text(encoding="utf-8")
    assert "workflow.info().workflow_id[:8]" not in src


def test_staging_writer_dedup_and_person_id_guard() -> None:
    src = (REPO_ROOT / "packages" / "database" / "repositories" / "staging_writer.py").read_text(encoding="utf-8")
    assert "deduped_companies" in src
    assert "deduped_people" in src
    assert "raw_person_id" in src


def test_fdic_preserves_plus_prefixed_phone_and_forwards_limit() -> None:
    fdic_src = (REPO_ROOT / "packages" / "scrapers" / "federal" / "fetch_fdic.py").read_text(encoding="utf-8")
    wrapper_src = (REPO_ROOT / "packages" / "scrapers" / "federal" / "fdic_scraper.py").read_text(encoding="utf-8")
    assert 'if phone.startswith("+") and 10 <= len(digits) <= 15:' in fdic_src
    assert "limit=limit" in wrapper_src

