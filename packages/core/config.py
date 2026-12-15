"""Shared Pydantic configuration management for DataExtraction B2B Platform."""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from typing import Any, Literal
from urllib.parse import quote_plus

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from packages.core.exceptions import ConfigurationError

REPO_ROOT = Path(__file__).resolve().parents[2]


def _should_skip_dotenv() -> bool:
    return os.getenv("DEX_SKIP_DOTENV", "").strip().lower() in ("1", "true", "yes", "on")


_PLACEHOLDER_MARKERS = (
    "change-me",
    "changeme",
    "default",
    "secret",
    "password",
)


class PlatformSettings(BaseSettings):
    """Typed, environment-portable configuration for local, on-prem, and AWS targets."""

    model_config = SettingsConfigDict(
        env_file=None,
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # Application
    app_name: str = Field(default="DataExtraction B2B", alias="APP_NAME")
    environment: Literal["development", "test", "staging", "production"] = Field(
        default="development", alias="ENVIRONMENT"
    )
    debug: bool = Field(default=True, alias="DEBUG")
    log_level: str = Field(default="INFO", alias="LOG_LEVEL")
    log_format: Literal["standard", "json"] = Field(default="standard", alias="LOG_FORMAT")
    tenant_isolation_enforced: bool = Field(default=True, alias="TENANT_ISOLATION_ENFORCED")

    # API Server
    api_host: str = Field(default="127.0.0.1", alias="API_HOST")
    api_port: int = Field(default=8000, alias="API_PORT")
    api_v1_prefix: str = Field(default="/api/v1", alias="API_V1_PREFIX")
    cors_origins: str = Field(
        default="http://localhost:3000,http://127.0.0.1:3000", alias="CORS_ORIGINS"
    )

    # PostgreSQL (Application Database)
    postgres_host: str = Field(default="localhost", alias="POSTGRES_HOST")
    postgres_port: int = Field(default=5433, alias="POSTGRES_PORT")
    postgres_db: str = Field(default="dataextraction", alias="POSTGRES_DB")
    postgres_user: str = Field(default="dex_app", alias="POSTGRES_USER")
    postgres_password: str = Field(default="change-me-local-app-password", alias="POSTGRES_PASSWORD")
    postgres_pool_size: int = Field(default=20, alias="POSTGRES_POOL_SIZE")
    postgres_max_overflow: int = Field(default=10, alias="POSTGRES_MAX_OVERFLOW")
    postgres_pool_timeout: int = Field(default=30, alias="POSTGRES_POOL_TIMEOUT")

    # PostgreSQL (Separate Temporal Database Ownership)
    temporal_postgres_host: str = Field(default="localhost", alias="TEMPORAL_POSTGRES_HOST")
    temporal_postgres_port: int = Field(default=5433, alias="TEMPORAL_POSTGRES_PORT")
    temporal_postgres_db: str = Field(default="temporal", alias="TEMPORAL_POSTGRES_DB")
    temporal_postgres_user: str = Field(default="temporal_user", alias="TEMPORAL_POSTGRES_USER")
    temporal_postgres_password: str = Field(
        default="change-me-local-temporal-password", alias="TEMPORAL_POSTGRES_PASSWORD"
    )

    # Temporal Orchestration
    temporal_host: str = Field(default="localhost:7233", alias="TEMPORAL_HOST")
    temporal_namespace: str = Field(default="dataextraction", alias="TEMPORAL_NAMESPACE")
    temporal_task_queue_prefix: str = Field(default="dex", alias="TEMPORAL_TASK_QUEUE_PREFIX")

    # Redis / Valkey Cache
    redis_host: str = Field(default="localhost", alias="REDIS_HOST")
    redis_port: int = Field(default=6379, alias="REDIS_PORT")
    redis_password: str = Field(default="change-me-local-redis-password", alias="REDIS_PASSWORD")
    redis_db: int = Field(default=0, alias="REDIS_DB")

    # Object Storage (MinIO locally / S3 in AWS)
    storage_backend: Literal["minio", "s3"] = Field(default="minio", alias="STORAGE_BACKEND")
    minio_endpoint: str = Field(default="http://localhost:9000", alias="MINIO_ENDPOINT")
    minio_access_key: str = Field(default="minioadmin", alias="MINIO_ACCESS_KEY")
    minio_secret_key: str = Field(
        default="change-me-local-minio-password", alias="MINIO_SECRET_KEY"
    )
    s3_bucket_name: str = Field(default="dataextraction-lakehouse", alias="S3_BUCKET_NAME")
    s3_region: str = Field(default="us-east-1", alias="S3_REGION")
    s3_use_ssl: bool = Field(default=False, alias="S3_USE_SSL")

    # DuckDB & DuckLake
    duckdb_path: str = Field(default="data/processed/analytics.duckdb", alias="DUCKDB_PATH")
    ducklake_catalog_path: str = Field(
        default="data/processed/ducklake_catalog.duckdb", alias="DUCKLAKE_CATALOG_PATH"
    )
    ducklake_data_path: str = Field(default="data/processed/ducklake_files", alias="DUCKLAKE_DATA_PATH")

    # Local LLM Runtime (Ollama)
    ollama_enabled: bool = Field(default=True, alias="OLLAMA_ENABLED")
    ollama_base_url: str = Field(default="http://localhost:11434", alias="OLLAMA_BASE_URL")
    ollama_model: str = Field(default="llama3.1:8b", alias="OLLAMA_MODEL")
    ollama_timeout_seconds: float = Field(default=15.0, alias="OLLAMA_TIMEOUT_SECONDS")
    ollama_keep_alive: str = Field(default="30m", alias="OLLAMA_KEEP_ALIVE")

    # Permitted Source Discovery (SearXNG)
    searxng_base_url: str = Field(default="http://localhost:8080", alias="SEARXNG_BASE_URL")

    # Stage 1 Authorized Sources
    google_maps_collection_mode: Literal["fixture", "search_rpc"] = Field(
        default="fixture", alias="GOOGLE_MAPS_COLLECTION_MODE"
    )
    google_maps_search_hl: str = Field(default="en", alias="GOOGLE_MAPS_SEARCH_HL")
    google_maps_search_gl: str = Field(default="us", alias="GOOGLE_MAPS_SEARCH_GL")
    google_maps_request_timeout_seconds: float = Field(
        default=15.0, alias="GOOGLE_MAPS_REQUEST_TIMEOUT_SECONDS"
    )
    google_maps_max_concurrency: int = Field(default=3, alias="GOOGLE_MAPS_MAX_CONCURRENCY")
    google_maps_max_playwright_sessions: int = Field(
        default=1, alias="GOOGLE_MAPS_MAX_PLAYWRIGHT_SESSIONS"
    )
    google_maps_rate_limit_rps: float = Field(default=2.0, alias="GOOGLE_MAPS_RATE_LIMIT_RPS")
    google_maps_max_retries: int = Field(default=2, alias="GOOGLE_MAPS_MAX_RETRIES")
    google_maps_max_subdivision_depth: int = Field(
        default=2, alias="GOOGLE_MAPS_MAX_SUBDIVISION_DEPTH"
    )
    google_maps_result_threshold: int = Field(default=20, alias="GOOGLE_MAPS_RESULT_THRESHOLD")
    sec_edgar_user_agent: str = Field(
        default="DataExtractionB2B admin@example.com", alias="SEC_EDGAR_USER_AGENT"
    )
    denue_api_token: str = Field(default="", alias="DENUE_API_TOKEN")
    census_data_api_key: str = Field(default="", alias="CENSUS_DATA_API_KEY")
    sam_gov_api_key: str = Field(default="", alias="SAM_GOV_API_KEY")

    # Security & Auth
    auth_secret_key: str = Field(
        default="change-me-dev-only-jwt-secret-min-32-chars", alias="AUTH_SECRET_KEY"
    )
    auth_algorithm: str = Field(default="HS256", alias="AUTH_ALGORITHM")
    auth_access_token_expire_minutes: int = Field(
        default=60, alias="AUTH_ACCESS_TOKEN_EXPIRE_MINUTES"
    )

    # Observability
    prometheus_enabled: bool = Field(default=True, alias="PROMETHEUS_ENABLED")
    otel_service_name: str = Field(default="dataextraction-b2b", alias="OTEL_SERVICE_NAME")
    otel_exporter_otlp_endpoint: str = Field(default="", alias="OTEL_EXPORTER_OTLP_ENDPOINT")

    @field_validator("environment", mode="before")
    @classmethod
    def _normalize_environment(cls, value: str) -> str:
        raw = str(value or "development").strip().lower()
        aliases = {"dev": "development", "prod": "production"}
        return aliases.get(raw, raw)

    @property
    def is_production(self) -> bool:
        return self.environment == "production"

    @property
    def cors_origin_list(self) -> list[str]:
        return [item.strip() for item in self.cors_origins.split(",") if item.strip()]

    def postgres_dsn(self, *, driver: str = "postgresql+psycopg2", masked: bool = False) -> str:
        """Build the application PostgreSQL DSN, masking credentials when requested."""
        pwd = "****" if masked else quote_plus(self.postgres_password)
        return (
            f"{driver}://{quote_plus(self.postgres_user)}:{pwd}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    def temporal_postgres_dsn(self, *, masked: bool = False) -> str:
        """Build the Temporal PostgreSQL DSN with separate DB ownership."""
        pwd = "****" if masked else quote_plus(self.temporal_postgres_password)
        return (
            f"postgresql://{quote_plus(self.temporal_postgres_user)}:{pwd}"
            f"@{self.temporal_postgres_host}:{self.temporal_postgres_port}/{self.temporal_postgres_db}"
        )

    def redis_url(self, *, masked: bool = False) -> str:
        """Build the Redis connection URI, masking password when requested."""
        if not self.redis_password:
            return f"redis://{self.redis_host}:{self.redis_port}/{self.redis_db}"
        pwd = "****" if masked else quote_plus(self.redis_password)
        return f"redis://:{pwd}@{self.redis_host}:{self.redis_port}/{self.redis_db}"

    def validate_runtime_security(self) -> None:
        """Fail fast in staging/production when insecure placeholder credentials remain."""
        if self.environment not in ("staging", "production"):
            return

        failures: list[str] = []
        checks = {
            "POSTGRES_PASSWORD": self.postgres_password,
            "TEMPORAL_POSTGRES_PASSWORD": self.temporal_postgres_password,
            "AUTH_SECRET_KEY": self.auth_secret_key,
        }
        for name, val in checks.items():
            lowered = val.strip().lower()
            if not lowered or any(marker in lowered for marker in _PLACEHOLDER_MARKERS):
                failures.append(name)

        if len(self.auth_secret_key) < 32:
            failures.append("AUTH_SECRET_KEY(<32 chars)")

        if self.postgres_user == self.temporal_postgres_user:
            failures.append("POSTGRES_USER==TEMPORAL_POSTGRES_USER (must be separated)")

        if failures:
            raise ConfigurationError(
                "Insecure or invalid runtime configuration for non-development environment",
                details={"invalid_fields": failures, "environment": self.environment},
            )


@lru_cache(maxsize=1)
def get_settings() -> PlatformSettings:
    """Return cached PlatformSettings instance, respecting DEX_SKIP_DOTENV dynamically."""
    settings_cls: Any = PlatformSettings
    if not _should_skip_dotenv():
        env_path = REPO_ROOT / ".env"
        if env_path.exists():
            return settings_cls(_env_file=env_path)
    return settings_cls(_env_file=None)


def reload_settings() -> PlatformSettings:
    """Clear settings cache and reload from environment variables."""
    get_settings.cache_clear()
    return get_settings()
