"""Reusable config-driven Open Directory connector implementation."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import httpx

from packages.agents.stage_1_discovery.base_connector import (
    BaseDiscoveryConnector,
    CollectionMode,
    ConnectorMetadata,
    DiscoveryPageResult,
    DiscoverySearchQuery,
    SourceChannel,
    validate_public_https_url,
)
from packages.agents.stage_1_discovery.open_directories.framework.config import (
    DirectoryConnectorConfig,
)
from packages.agents.stage_1_discovery.open_directories.framework.extractor import (
    extract_directory_records,
    extract_dot_path,
)
from packages.core.config import PlatformSettings
from packages.core.exceptions import (
    BlockedAccessError,
    ConnectorError,
    RateLimitError,
    SourcePolicyError,
)
from packages.core.logging import get_logger, redact_text

_logger = get_logger("packages.agents.stage_1_discovery.open_directories")


def metadata_from_directory_config(config: DirectoryConnectorConfig) -> ConnectorMetadata:
    """Convert a DirectoryConnectorConfig into source-registry ConnectorMetadata."""
    return ConnectorMetadata(
        source_key=config.source_key,
        display_name=config.display_name,
        channel=SourceChannel.OPEN_DIRECTORY.value,
        connector_class=config.connector_class,
        country_scope=config.country_scope,
        base_url=config.base_url,
        auth_mode=config.auth.mode,
        rate_limit_rps=config.rate_limit_rps,
        license_name=config.license_name,
        attribution_text=config.attribution_text,
        config_json={
            "directory_kind": config.directory_kind.value,
            "pagination_mode": config.pagination.mode,
            "page_size": config.pagination.page_size,
            "retry_max_attempts": config.retry_max_attempts,
        },
    )


def _parse_offset(cursor_token: str | None) -> int:
    if not cursor_token:
        return 0
    if cursor_token.startswith("offset:"):
        try:
            return max(0, int(cursor_token.split(":", 1)[1]))
        except ValueError:
            return 0
    return 0


class ConfiguredOpenDirectoryConnector(BaseDiscoveryConnector):
    """Independent Open Directory connector driven cleanly by DirectoryConnectorConfig."""

    def __init__(
        self,
        config: DirectoryConnectorConfig,
        *,
        fixture_records: tuple[dict[str, Any], ...] = (),
        http_transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        super().__init__(metadata_from_directory_config(config))
        self.config = config
        self._fixture_records = fixture_records
        self._http_transport = http_transport

    async def validate_access(
        self,
        query: DiscoverySearchQuery,
        *,
        settings: PlatformSettings,
    ) -> None:
        if query.mode == CollectionMode.FIXTURE:
            return

        auth = self.config.auth
        if auth.mode != "none" and auth.settings_attr:
            val = str(getattr(settings, auth.settings_attr, "") or "").strip()
            if not val:
                raise SourcePolicyError(
                    f"Missing required credential configuration ({auth.settings_attr}) "
                    f"for live directory {self.config.source_key!r}",
                    source_name=self.config.source_key,
                )

    async def fetch_page(
        self,
        query: DiscoverySearchQuery,
        *,
        settings: PlatformSettings,
    ) -> DiscoveryPageResult:
        await self.validate_access(query, settings=settings)
        await self.throttle()

        if query.mode == CollectionMode.FIXTURE:
            return self._fetch_fixture_page(query)
        return await self._fetch_live_page(query, settings=settings)

    def _matches_fixture(self, item: dict[str, Any], query: DiscoverySearchQuery) -> bool:
        area = query.area
        item_country = extract_dot_path(item, self.config.country_path)
        item_state = extract_dot_path(item, self.config.state_path)
        if area.country_code and item_country:
            if str(item_country).upper() != area.country_code.upper():
                return False
        if area.state_code and item_state:
            if str(item_state).upper() != area.state_code.upper():
                return False
        if query.keyword:
            kw = query.keyword.lower()
            if kw not in str(item).lower():
                return False
        if query.since_timestamp is not None and item.get("updated_at"):
            rec_ts = datetime.fromisoformat(str(item["updated_at"]))
            since = (
                query.since_timestamp
                if query.since_timestamp.tzinfo is not None
                else query.since_timestamp.replace(tzinfo=timezone.utc)
            )
            if rec_ts < since:
                return False
        return True

    def _fetch_fixture_page(self, query: DiscoverySearchQuery) -> DiscoveryPageResult:
        filtered = [row for row in self._fixture_records if self._matches_fixture(row, query)]
        offset = _parse_offset(query.cursor_token)
        page_size = max(1, query.page_size or self.config.pagination.page_size)
        slice_rows = filtered[offset : offset + page_size]
        next_offset = offset + len(slice_rows)
        has_more = next_offset < len(filtered)
        next_cursor = f"offset:{next_offset}" if has_more else None
        page_number = (offset // page_size) + 1

        raw_envelope = {
            self.config.pagination.records_path: slice_rows,
            "total_matched": len(filtered),
            "offset": offset,
            "has_more": has_more,
            "next_cursor": next_cursor,
        }
        records = extract_directory_records(
            raw_envelope,
            config=self.config,
            default_country=query.area.country_code,
            default_state=query.area.state_code,
        )
        return DiscoveryPageResult(
            records=records,
            raw_response_payload=raw_envelope,
            page_number=page_number,
            next_cursor=next_cursor,
            has_more=has_more,
            metadata={
                "mode": CollectionMode.FIXTURE.value,
                "directory_kind": self.config.directory_kind.value,
                "license": self.config.license_name,
            },
        )

    async def _fetch_live_page(
        self,
        query: DiscoverySearchQuery,
        *,
        settings: PlatformSettings,
    ) -> DiscoveryPageResult:
        url = validate_public_https_url(self.config.base_url)
        headers: dict[str, str] = {"Accept": "application/json"}
        params: dict[str, Any] = {}

        auth = self.config.auth
        if auth.mode != "none" and auth.settings_attr:
            secret_val = str(getattr(settings, auth.settings_attr, "") or "").strip()
            if auth.mode in ("user_agent", "api_key_header") and auth.header_name:
                headers[auth.header_name] = secret_val
            elif auth.mode == "query_token" and auth.query_param_name:
                params[auth.query_param_name] = secret_val

        if query.cursor_token:
            params["cursor"] = query.cursor_token
        if query.page_size:
            params["limit"] = min(100, max(1, query.page_size))

        async with httpx.AsyncClient(timeout=15.0, transport=self._http_transport) as client:
            resp = await client.get(url, headers=headers, params=params)

        if resp.status_code == 429:
            raise RateLimitError(
                f"Directory {self.config.source_key} rate limited",
                source_name=self.config.source_key,
                status_code=429,
            )
        if resp.status_code in (401, 403):
            raise BlockedAccessError(
                f"Directory {self.config.source_key} denied access (HTTP {resp.status_code})",
                source_name=self.config.source_key,
                status_code=resp.status_code,
            )
        if resp.status_code >= 400:
            raise ConnectorError(
                f"Directory {self.config.source_key} error HTTP {resp.status_code}: "
                f"{redact_text(resp.text[:300])}",
                source_name=self.config.source_key,
                status_code=resp.status_code,
                retryable=resp.status_code >= 500,
            )

        payload = resp.json()
        if isinstance(payload, list):
            payload = {self.config.pagination.records_path: payload}

        records = extract_directory_records(
            payload,
            config=self.config,
            default_country=query.area.country_code,
            default_state=query.area.state_code,
        )
        next_cursor_raw = extract_dot_path(payload, self.config.pagination.cursor_path)
        has_more_raw = extract_dot_path(payload, self.config.pagination.has_more_path)
        next_cursor = str(next_cursor_raw) if next_cursor_raw else None
        has_more = bool(has_more_raw) if has_more_raw is not None else bool(next_cursor)

        _logger.info(
            "Fetched Open Directory page",
            extra={
                "source": self.config.source_key,
                "metadata": {"count": len(records), "has_more": has_more},
            },
        )
        return DiscoveryPageResult(
            records=records,
            raw_response_payload=payload,
            page_number=int(query.extra_params.get("page_number", 1)),
            next_cursor=next_cursor,
            has_more=has_more,
            metadata={
                "mode": CollectionMode.LIVE_API.value,
                "directory_kind": self.config.directory_kind.value,
            },
        )
