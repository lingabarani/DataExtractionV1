"""Bootstrap helpers registering built-in authorized Stage 1 connectors cleanly."""

from __future__ import annotations

from sqlalchemy.orm import Session

from packages.agents.stage_1_discovery.google_maps.connector import (
    GOOGLE_MAPS_METADATA,
    GoogleMapsConnector,
)
from packages.agents.stage_1_discovery.open_directories.connectors import (
    INEGI_DENUE_METADATA,
    SEC_EDGAR_METADATA,
    create_inegi_denue_connector,
    create_sec_edgar_connector,
)
from packages.agents.stage_1_discovery.source_registry import (
    SourceRegistryService,
    get_global_source_registry,
)


def register_builtin_stage1_connectors(
    registry: SourceRegistryService | None = None,
) -> SourceRegistryService:
    """Register Google Maps and built-in Open Directory connectors idempotently."""
    target = registry or get_global_source_registry()
    if target.get_entry(GOOGLE_MAPS_METADATA.source_key) is None:
        target.register_connector(GOOGLE_MAPS_METADATA, GoogleMapsConnector)
    if target.get_entry(SEC_EDGAR_METADATA.source_key) is None:
        target.register_connector(SEC_EDGAR_METADATA, create_sec_edgar_connector)
    if target.get_entry(INEGI_DENUE_METADATA.source_key) is None:
        target.register_connector(INEGI_DENUE_METADATA, create_inegi_denue_connector)
    return target


def sync_builtin_stage1_sources(
    session: Session,
    *,
    registry: SourceRegistryService | None = None,
    approved_policy: bool = True,
    approved_by: str = "stage1_bootstrap",
    allow_live_collection: bool = False,
) -> list[str]:
    """Ensure built-in connectors exist in PostgreSQL source_registry tables."""
    reg = register_builtin_stage1_connectors(registry)
    synced: list[str] = []
    for key in reg.list_registered_keys():
        reg.sync_to_database(
            session,
            key,
            enabled=True,
            approved_policy=approved_policy,
            approved_by=approved_by if approved_policy else None,
            allow_live_collection=allow_live_collection,
            policy_notes="Built-in Stage 1 connector synchronized",
        )
        synced.append(key)
    return synced
