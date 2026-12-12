"""Independent declarative configuration schema for Source B Open Directory connectors."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum


class DirectoryKind(StrEnum):
    """Approved public directory and registry classifications."""

    GOVERNMENT_REGISTRY = "government_registry"
    STATE_REGISTRY = "state_registry"
    FEDERAL_REGISTRY = "federal_registry"
    PUBLIC_DIRECTORY = "public_directory"
    INDUSTRY_DIRECTORY = "industry_directory"
    OPEN_DATA_PORTAL = "open_data_portal"
    PUBLIC_DATASET = "public_dataset"


@dataclass(frozen=True)
class DirectoryAuthConfig:
    """Authentication configuration referencing secret field names cleanly."""

    mode: str = "none"  # none | user_agent | api_key_header | query_token
    header_name: str | None = None
    query_param_name: str | None = None
    settings_attr: str | None = None


@dataclass(frozen=True)
class DirectoryPaginationConfig:
    """Pagination strategy descriptor for an Open Directory endpoint."""

    mode: str = "offset"  # offset | cursor | page
    page_size: int = 25
    records_path: str = "records"
    cursor_path: str | None = "next_cursor"
    has_more_path: str | None = "has_more"


@dataclass(frozen=True)
class FieldMappingRule:
    """Maps one or more source JSON paths onto a normalized directory record field."""

    target_field: str
    source_paths: tuple[str, ...]
    transform: str | None = None  # strip | upper | lower | float | int
    required: bool = False


@dataclass(frozen=True)
class DirectoryConnectorConfig:
    """Complete independent configuration for one Open Directory connector."""

    source_key: str
    display_name: str
    directory_kind: DirectoryKind
    country_scope: tuple[str, ...]
    base_url: str
    license_name: str
    attribution_text: str
    connector_class: str = (
        "packages.agents.stage_1_discovery.open_directories.framework.connector."
        "ConfiguredOpenDirectoryConnector"
    )
    auth: DirectoryAuthConfig = field(default_factory=DirectoryAuthConfig)
    pagination: DirectoryPaginationConfig = field(default_factory=DirectoryPaginationConfig)
    rate_limit_rps: float = 2.0
    retry_max_attempts: int = 3
    retention_days: int = 365
    external_id_paths: tuple[str, ...] = ("id",)
    country_path: str | None = "country"
    state_path: str | None = "state"
    field_mappings: tuple[FieldMappingRule, ...] = ()
