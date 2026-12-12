"""Extensible Stage 1 source registry bridging Python connectors and PostgreSQL metadata."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

from sqlalchemy.orm import Session

from packages.agents.stage_1_discovery.base_connector import (
    BaseDiscoveryConnector,
    CollectionMode,
    ConnectorMetadata,
)
from packages.agents.stage_1_discovery.source_registry.policy import (
    PolicyValidationReport,
    SourcePolicyValidator,
    assert_not_disallowed_source,
)
from packages.core.config import PlatformSettings
from packages.database.models import SourceDefinition, SourcePolicy
from packages.database.repositories import SourceRegistryRepository

ConnectorFactory = Callable[[], BaseDiscoveryConnector]


@dataclass(frozen=True)
class RegisteredConnectorEntry:
    """In-memory connector binding capable of instantiating an approved connector."""

    metadata: ConnectorMetadata
    factory: ConnectorFactory


class SourceRegistryService:
    """Pluggable connector registry supporting zero-rewrite addition of future approved sources."""

    def __init__(self) -> None:
        self._connectors: dict[str, RegisteredConnectorEntry] = {}

    def register_connector(
        self,
        metadata: ConnectorMetadata,
        factory: ConnectorFactory,
        *,
        overwrite: bool = False,
    ) -> None:
        """Register an approved connector implementation without altering existing sources."""
        assert_not_disallowed_source(
            source_key=metadata.source_key,
            base_url=metadata.base_url,
            connector_class=metadata.connector_class,
        )
        if metadata.source_key in self._connectors and not overwrite:
            raise ValueError(f"Connector {metadata.source_key!r} is already registered")
        self._connectors[metadata.source_key] = RegisteredConnectorEntry(
            metadata=metadata,
            factory=factory,
        )

    def unregister_connector(self, source_key: str) -> None:
        self._connectors.pop(source_key, None)

    def get_entry(self, source_key: str) -> RegisteredConnectorEntry | None:
        return self._connectors.get(source_key)

    def create_connector(self, source_key: str) -> BaseDiscoveryConnector:
        entry = self._connectors.get(source_key)
        if entry is None:
            raise KeyError(f"Unknown Stage 1 connector key: {source_key!r}")
        return entry.factory()

    def list_registered_keys(self, *, channel: str | None = None) -> list[str]:
        keys = [
            key
            for key, entry in self._connectors.items()
            if channel is None or entry.metadata.channel == channel
        ]
        return sorted(keys)

    def sync_to_database(
        self,
        session: Session,
        source_key: str,
        *,
        enabled: bool = True,
        approved_policy: bool = False,
        approved_by: str | None = None,
        allow_live_collection: bool = False,
        retention_days: int = 365,
        policy_notes: str | None = None,
    ) -> tuple[SourceDefinition, SourcePolicy | None]:
        """Persist connector metadata and optional usage policy into source_registry tables."""
        entry = self._connectors.get(source_key)
        if entry is None:
            raise KeyError(f"Cannot sync unregistered connector {source_key!r}")

        meta = entry.metadata
        repo = SourceRegistryRepository(session)
        src = repo.upsert_source(
            source_key=meta.source_key,
            display_name=meta.display_name,
            channel=meta.channel,
            connector_class=meta.connector_class,
            country_scope=list(meta.country_scope),
            base_url=meta.base_url,
            auth_mode=meta.auth_mode,
            rate_limit_rps=meta.rate_limit_rps,
            license_name=meta.license_name,
            attribution_text=meta.attribution_text,
            enabled=enabled,
            config_json=dict(meta.config_json),
        )
        policy: SourcePolicy | None = None
        if approved_policy or policy_notes is not None:
            policy = repo.upsert_policy(
                source_key=meta.source_key,
                policy_version="v1",
                approved=approved_policy,
                approved_by=approved_by,
                allowed_countries=list(meta.country_scope),
                retention_days=retention_days,
                allow_live_collection=allow_live_collection,
                robots_required=True,
                notes=policy_notes,
            )
        return src, policy

    def authorize_execution(
        self,
        session: Session,
        source_key: str,
        *,
        mode: CollectionMode,
        country_code: str | None,
        settings: PlatformSettings,
    ) -> tuple[SourceDefinition, PolicyValidationReport, BaseDiscoveryConnector]:
        """Validate DB policy, enforce OS/architecture constraints, and build connector."""
        repo = SourceRegistryRepository(session)
        source = repo.get_by_key(source_key)
        policy = repo.get_active_policy(source_key) if source is not None else None
        verdict = SourcePolicyValidator.validate(
            source,
            policy,
            mode=mode,
            country_code=country_code,
            settings=settings,
            source_key_hint=source_key,
        )
        connector = self.create_connector(source_key)
        assert source is not None
        return source, verdict, connector


_GLOBAL_SOURCE_REGISTRY = SourceRegistryService()


def get_global_source_registry() -> SourceRegistryService:
    """Return process-wide pluggable Stage 1 connector registry."""
    return _GLOBAL_SOURCE_REGISTRY
