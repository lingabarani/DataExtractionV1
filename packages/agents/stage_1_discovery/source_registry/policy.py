"""Source policy enforcement preventing unauthorized sources and disallowed OSM/Overpass usage."""

from __future__ import annotations

from dataclasses import dataclass

from packages.agents.stage_1_discovery.base_connector import CollectionMode
from packages.core.config import PlatformSettings
from packages.core.exceptions import SourcePolicyError
from packages.database.models import SourceDefinition, SourcePolicy

_BANNED_SOURCE_MARKERS: tuple[str, ...] = (
    "osm",
    "openstreetmap",
    "overpass",
    "overpass-api",
)

_ALLOWED_COUNTRIES_DEFAULT: frozenset[str] = frozenset({"US", "MX"})


@dataclass(frozen=True)
class PolicyValidationReport:
    """Approved runtime policy verdict attached to a Stage 1 job."""

    source_key: str
    channel: str
    policy_version: str
    allowed_countries: tuple[str, ...]
    retention_days: int
    allow_live_collection: bool
    robots_required: bool


def assert_not_disallowed_source(
    *,
    source_key: str,
    base_url: str | None = None,
    connector_class: str | None = None,
) -> None:
    """Strictly forbid OpenStreetMap and Overpass API connectors or fallbacks."""
    haystacks = (
        source_key.lower(),
        (base_url or "").lower(),
        (connector_class or "").lower(),
    )
    for text in haystacks:
        for marker in _BANNED_SOURCE_MARKERS:
            if marker in text:
                raise SourcePolicyError(
                    f"Disallowed source {source_key!r}: OpenStreetMap and Overpass API "
                    "are explicitly prohibited by platform architecture rules.",
                    source_name=source_key,
                    details={"marker": marker},
                )


class SourcePolicyValidator:
    """Enforces source approval, country bounds, credential presence, and live collection gates."""

    @staticmethod
    def validate(
        source: SourceDefinition | None,
        policy: SourcePolicy | None,
        *,
        mode: CollectionMode,
        country_code: str | None = None,
        settings: PlatformSettings,
        source_key_hint: str = "unknown",
    ) -> PolicyValidationReport:
        assert_not_disallowed_source(source_key=source_key_hint)
        if source is None:
            raise SourcePolicyError(
                f"Source {source_key_hint!r} is not registered in source_registry.sources",
                source_name=source_key_hint,
            )

        assert_not_disallowed_source(
            source_key=source.source_key,
            base_url=source.base_url,
            connector_class=source.connector_class,
        )

        if not source.enabled:
            raise SourcePolicyError(
                f"Source {source.source_key!r} is disabled",
                source_name=source.source_key,
            )

        if policy is None or not policy.approved:
            raise SourcePolicyError(
                f"Source {source.source_key!r} lacks an approved active SourcePolicy",
                source_name=source.source_key,
            )

        allowed = tuple(c.upper() for c in (policy.allowed_countries or source.country_scope))
        if not allowed:
            allowed = tuple(sorted(_ALLOWED_COUNTRIES_DEFAULT))

        if country_code is not None and country_code.upper() not in allowed:
            raise SourcePolicyError(
                f"Country {country_code!r} is not permitted for source {source.source_key!r} "
                f"(allowed={allowed})",
                source_name=source.source_key,
                details={"country_code": country_code, "allowed_countries": list(allowed)},
            )

        if mode in (CollectionMode.LIVE_API, CollectionMode.SEARCH_RPC) and not policy.allow_live_collection:
            raise SourcePolicyError(
                f"Live collection is blocked for source {source.source_key!r} "
                "(policy.allow_live_collection=False); use controlled fixtures or obtain "
                "explicit authorization before enabling live collection.",
                source_name=source.source_key,
            )

        if mode in (CollectionMode.LIVE_API, CollectionMode.SEARCH_RPC):
            _validate_live_credentials(source, settings)

        return PolicyValidationReport(
            source_key=source.source_key,
            channel=source.channel,
            policy_version=policy.policy_version,
            allowed_countries=allowed,
            retention_days=policy.retention_days,
            allow_live_collection=policy.allow_live_collection,
            robots_required=policy.robots_required,
        )


def _validate_live_credentials(source: SourceDefinition, settings: PlatformSettings) -> None:
    """Verify required authorized credentials/headers exist without logging secrets."""
    key = source.source_key.lower()
    if source.auth_mode == "none":
        return
    if "denue" in key and not settings.denue_api_token.strip():
        raise SourcePolicyError(
            "DENUE_API_TOKEN is missing; live INEGI DENUE collection requires a token.",
            source_name=source.source_key,
        )
    if "sec_edgar" in key and not settings.sec_edgar_user_agent.strip():
        raise SourcePolicyError(
            "SEC_EDGAR_USER_AGENT is required by SEC EDGAR fair-access rules.",
            source_name=source.source_key,
        )
