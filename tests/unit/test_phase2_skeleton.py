"""Phase 2 skeleton verification tests: structure, imports, config, logging, and exceptions."""

from __future__ import annotations

import importlib
import io
import json
import logging
from pathlib import Path

import pytest

from packages.core import (
    BlockedAccessError,
    ConfigurationError,
    DataExtractionError,
    PlatformSettings,
    RateLimitError,
    SourcePolicyError,
    SSRFSecurityError,
    configure_logging,
    get_logger,
    get_settings,
    mask_secret,
    redact_mapping,
    redact_text,
    reload_settings,
)
from packages.core.logging import JsonLogFormatter, RedactingFilter

REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize(
    "module_name",
    [
        "apps",
        "apps.api",
        "apps.api.app",
        "apps.api.app.api",
        "apps.api.app.api.v1",
        "apps.api.app.api.v1.endpoints",
        "apps.api.app.core",
        "apps.api.app.middleware",
        "apps.api.app.schemas",
        "apps.api.app.dependencies",
        "packages",
        "packages.core",
        "packages.core.config",
        "packages.core.logging",
        "packages.core.exceptions",
        "packages.database",
        "packages.database.models",
        "packages.database.repositories",
        "packages.database.migrations",
        "packages.workflows",
        "packages.workflows.activities",
        "packages.workflows.workers",
        "packages.agents",
        "packages.agents.stage_1_discovery",
        "packages.agents.stage_1_discovery.source_registry",
        "packages.agents.stage_1_discovery.google_maps",
        "packages.agents.stage_1_discovery.open_directories",
        "packages.agents.stage_1_discovery.open_directories.framework",
        "packages.agents.stage_1_discovery.open_directories.connectors",
        "packages.agents.stage_2_enrichment",
        "packages.agents.stage_3_identity",
        "packages.agents.stage_4_contacts",
        "packages.agents.stage_5_validation",
        "packages.agents.stage_6_publication",
        "packages.agents.stage_7_serving",
        "packages.integrations",
        "packages.integrations.temporal",
        "packages.integrations.postgres",
        "packages.integrations.duckdb",
        "packages.integrations.ducklake",
        "packages.integrations.minio",
        "packages.integrations.s3",
        "packages.integrations.redis",
        "packages.integrations.llm",
        "packages.services",
        "packages.services.checkpoint",
        "packages.services.publication",
        "packages.services.quality",
        "packages.services.audit",
        "packages.services.freshness",
    ],
)
def test_package_imports(module_name: str) -> None:
    mod = importlib.import_module(module_name)
    assert mod is not None


def test_required_skeleton_paths_exist() -> None:
    expected_paths = [
        ".env.example",
        ".gitignore",
        ".gitattributes",
        "pyproject.toml",
        "README.md",
        "Makefile",
        "docs/git-conventions.md",
        "apps/api/pyproject.toml",
        "apps/frontend/package.json",
        "apps/frontend/tsconfig.json",
        "apps/frontend/next.config.ts",
        "apps/frontend/app/layout.tsx",
        "apps/frontend/app/page.tsx",
        "apps/frontend/components",
        "apps/frontend/hooks",
        "apps/frontend/services",
        "deployment/docker",
        "deployment/local",
        "deployment/onprem",
        "deployment/aws",
        "data/raw/google_maps",
        "data/raw/open_directories",
        "data/staging",
        "data/processed",
        "data/quarantine",
        "data/exports",
        "scripts",
        "tests/contracts",
        "tests/integration",
        "tests/security",
        "tests/workflows",
        "tests/end_to_end",
    ]
    for rel in expected_paths:
        assert (REPO_ROOT / rel).exists(), f"Missing expected path: {rel}"


def test_settings_defaults_and_dsn_masking(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DEX_SKIP_DOTENV", "true")
    monkeypatch.setenv("ENVIRONMENT", "dev")
    monkeypatch.setenv("POSTGRES_PASSWORD", "supersecretpass")
    monkeypatch.setenv("REDIS_PASSWORD", "redispass123")
    settings = reload_settings()

    assert settings.environment == "development"
    assert not settings.is_production
    assert "supersecretpass" not in settings.postgres_dsn(masked=True)
    assert "****" in settings.postgres_dsn(masked=True)
    assert "redispass123" not in settings.redis_url(masked=True)
    settings.validate_runtime_security()


def test_settings_production_security_gate(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DEX_SKIP_DOTENV", "true")
    settings = PlatformSettings(
        ENVIRONMENT="production",
        POSTGRES_PASSWORD="change-me-local-app-password",
        AUTH_SECRET_KEY="short",
    )
    with pytest.raises(ConfigurationError):
        settings.validate_runtime_security()

    assert get_settings() is not None


def test_logging_redaction_and_json_format() -> None:
    assert mask_secret("abcdefgh1234") == "****1234"
    assert mask_secret("abc") == "****"
    assert mask_secret(None) == ""

    raw = "postgres://dex_app:TopSecret99@localhost:5433/db Bearer tok_1234567890abcdefg"
    scrubbed = redact_text(raw)
    assert "TopSecret99" not in scrubbed
    assert "tok_1234567890abcdefg" not in scrubbed

    sanitized_map = redact_mapping({"api_key": "12345", "nested": {"password": "pw", "ok": "v"}})
    assert sanitized_map["api_key"] == "[REDACTED]"
    assert sanitized_map["nested"]["password"] == "[REDACTED]"
    assert sanitized_map["nested"]["ok"] == "v"

    stream = io.StringIO()
    logger = logging.getLogger("test.phase2.redaction")
    logger.handlers.clear()
    logger.propagate = False
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonLogFormatter())
    handler.addFilter(RedactingFilter())
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)

    logger.info("Connecting postgresql://user:VerySecretPw@host:5433/db")
    record = json.loads(stream.getvalue().strip())
    assert "VerySecretPw" not in record["message"]
    assert record["service"] == "dataextraction-b2b"

    configure_logging(level="INFO", log_format="standard")
    bound = get_logger("test.phase2.bound").bind(stage="phase2", source="skeleton")
    with bound.timed("smoke_op", step="verify"):
        pass


def test_exception_hierarchy() -> None:
    base = DataExtractionError("boom", code="TEST_ERR", details={"k": "v"})
    assert base.to_dict() == {
        "error": "TEST_ERR",
        "message": "boom",
        "retryable": False,
        "details": {"k": "v"},
    }
    assert RateLimitError("slow down", source_name="denue", retry_after_seconds=2.5).retryable is True
    assert BlockedAccessError("captcha", source_name="gmaps", status_code=403).retryable is False
    assert SourcePolicyError("unapproved", source_name="x").retryable is False
    assert SSRFSecurityError("private ip").retryable is False
