"""Repository for Stage 1 source registry and policy validation."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from sqlalchemy import select

from packages.database.models.source_registry import SourceDefinition, SourcePolicy
from packages.database.repositories.base import BaseRepository


class SourceRegistryRepository(BaseRepository[SourceDefinition]):
    """CRUD and policy lookup operations for registered data sources."""

    model = SourceDefinition

    def get_by_key(self, source_key: str) -> SourceDefinition | None:
        stmt = select(SourceDefinition).where(SourceDefinition.source_key == source_key)
        return self.session.scalar(stmt)

    def list_enabled(self, *, channel: str | None = None) -> list[SourceDefinition]:
        stmt = select(SourceDefinition).where(SourceDefinition.enabled.is_(True))
        if channel is not None:
            stmt = stmt.where(SourceDefinition.channel == channel)
        stmt = stmt.order_by(SourceDefinition.source_key.asc())
        return list(self.session.scalars(stmt).all())

    def upsert_source(
        self,
        *,
        source_key: str,
        display_name: str,
        channel: str,
        connector_class: str,
        country_scope: list[str],
        base_url: str | None = None,
        auth_mode: str = "none",
        rate_limit_rps: float = 1.0,
        license_name: str = "Public",
        attribution_text: str | None = None,
        enabled: bool = True,
        config_json: dict[str, Any] | None = None,
    ) -> SourceDefinition:
        existing = self.get_by_key(source_key)
        if existing is not None:
            existing.display_name = display_name
            existing.channel = channel
            existing.connector_class = connector_class
            existing.country_scope = list(country_scope)
            existing.base_url = base_url
            existing.auth_mode = auth_mode
            existing.rate_limit_rps = rate_limit_rps
            existing.license_name = license_name
            existing.attribution_text = attribution_text
            existing.enabled = enabled
            existing.config_json = dict(config_json or {})
            self.session.flush()
            return existing

        entity = SourceDefinition(
            source_key=source_key,
            display_name=display_name,
            channel=channel,
            connector_class=connector_class,
            country_scope=list(country_scope),
            base_url=base_url,
            auth_mode=auth_mode,
            rate_limit_rps=rate_limit_rps,
            license_name=license_name,
            attribution_text=attribution_text,
            enabled=enabled,
            config_json=dict(config_json or {}),
        )
        return self.add(entity)

    def upsert_policy(
        self,
        *,
        source_key: str,
        policy_version: str = "v1",
        approved: bool = False,
        approved_by: str | None = None,
        allowed_countries: list[str] | None = None,
        retention_days: int = 365,
        allow_live_collection: bool = False,
        robots_required: bool = True,
        notes: str | None = None,
    ) -> SourcePolicy:
        source = self.get_by_key(source_key)
        if source is None:
            raise ValueError(f"Cannot attach policy to unknown source_key={source_key!r}")

        stmt = select(SourcePolicy).where(
            SourcePolicy.source_id == source.id,
            SourcePolicy.policy_version == policy_version,
        )
        existing = self.session.scalar(stmt)
        approved_at = datetime.now(timezone.utc) if approved else None
        countries = list(allowed_countries or source.country_scope)

        if existing is not None:
            existing.approved = approved
            existing.approved_by = approved_by
            existing.approved_at = approved_at
            existing.allowed_countries = countries
            existing.retention_days = retention_days
            existing.allow_live_collection = allow_live_collection
            existing.robots_required = robots_required
            existing.notes = notes
            self.session.flush()
            return existing

        policy = SourcePolicy(
            source_id=source.id,
            policy_version=policy_version,
            approved=approved,
            approved_by=approved_by,
            approved_at=approved_at,
            allowed_countries=countries,
            retention_days=retention_days,
            allow_live_collection=allow_live_collection,
            robots_required=robots_required,
            notes=notes,
        )
        self.session.add(policy)
        self.session.flush()
        return policy

    def get_active_policy(self, source_key: str) -> SourcePolicy | None:
        source = self.get_by_key(source_key)
        if source is None:
            return None
        stmt = (
            select(SourcePolicy)
            .where(SourcePolicy.source_id == source.id)
            .order_by(SourcePolicy.created_at.desc())
            .limit(1)
        )
        return self.session.scalar(stmt)
