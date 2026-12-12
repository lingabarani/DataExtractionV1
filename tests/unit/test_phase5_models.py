"""Phase 5 unit tests for database configuration, domain definitions, and ORM metadata."""

from __future__ import annotations

import pytest

import packages.database.models  # noqa: F401
from packages.core.config import reload_settings
from packages.database import ALL_DOMAINS, Base, DatabaseConfig, DatabaseDomain
from packages.database.repositories import SuppressionRepository


def test_logical_domains_cover_required_lifecycle() -> None:
    expected = {
        "source_registry",
        "raw_extraction",
        "staging_extraction",
        "identity_resolution",
        "contact_intelligence",
        "validation_quality",
        "publication_ledger",
        "search_projections",
        "audit_compliance",
        "freshness_ops",
    }
    assert set(ALL_DOMAINS) == expected
    assert DatabaseDomain.SOURCE_REGISTRY.value == "source_registry"


def test_database_config_masks_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DEX_SKIP_DOTENV", "true")
    monkeypatch.setenv("POSTGRES_PASSWORD", "MySecretDbPass!")
    settings = reload_settings()
    cfg = DatabaseConfig.from_settings(settings)
    assert "MySecretDbPass!" not in cfg.masked_dsn
    assert "****" in cfg.masked_dsn
    assert "MySecretDbPass" in cfg.dsn or "MySecretDbPass%21" in cfg.dsn


def test_orm_metadata_assigns_schemas_and_tables() -> None:
    table_names = set(Base.metadata.tables.keys())
    assert {
        "source_registry.sources",
        "source_registry.source_policies",
        "raw_extraction.raw_observations",
        "raw_extraction.collection_checkpoints",
        "staging_extraction.pipeline_runs",
        "staging_extraction.dead_letter_records",
        "audit_compliance.audit_events",
        "audit_compliance.field_provenance",
        "audit_compliance.suppression_entries",
    }.issubset(table_names)


def test_suppression_hash_is_deterministic_and_normalized() -> None:
    h1 = SuppressionRepository.hash_identifier("  User@Example.COM ")
    h2 = SuppressionRepository.hash_identifier("user@example.com")
    assert h1 == h2
    assert len(h1) == 64
