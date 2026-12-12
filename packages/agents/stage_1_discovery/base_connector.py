"""Common connector contract, query/response models, and safe HTTP rate limiting."""

from __future__ import annotations

import asyncio
import ipaddress
import socket
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from urllib.parse import urlparse

from packages.core.config import PlatformSettings
from packages.core.exceptions import SSRFSecurityError


class SourceChannel(StrEnum):
    """Canonical Stage 1 collection channels (strictly separated until Stage 3)."""

    GOOGLE_MAPS = "google_maps"
    OPEN_DIRECTORY = "open_directory"


class CollectionMode(StrEnum):
    """Authorized collection execution mode."""

    FIXTURE = "fixture"
    LIVE_API = "live_api"
    SEARCH_RPC = "search_rpc"


@dataclass(frozen=True)
class GeoSearchArea:
    """Geographic search filter supporting country, state, city, or coordinate radius."""

    country_code: str = "US"
    state_code: str | None = None
    city: str | None = None
    latitude: float | None = None
    longitude: float | None = None
    radius_km: float | None = None
    tile_id: str | None = None


@dataclass(frozen=True)
class DiscoverySearchQuery:
    """Normalized Stage 1 search request sent to an independent connector."""

    keyword: str = ""
    category: str | None = None
    area: GeoSearchArea = field(default_factory=GeoSearchArea)
    cursor_token: str | None = None
    page_size: int = 20
    max_pages: int = 5
    since_timestamp: datetime | None = None
    mode: CollectionMode = CollectionMode.FIXTURE
    run_id: str = "run-local"
    extra_params: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ConnectorMetadata:
    """Static descriptor and licensing attribution metadata for a registered connector."""

    source_key: str
    display_name: str
    channel: str
    connector_class: str
    country_scope: tuple[str, ...]
    base_url: str | None = None
    auth_mode: str = "none"
    rate_limit_rps: float = 1.0
    license_name: str = "Public"
    attribution_text: str | None = None
    config_json: dict[str, Any] = field(default_factory=dict)


@dataclass
class RawListingRecord:
    """Source-isolated business listing record captured during Stage 1."""

    external_record_id: str
    source_key: str
    source_channel: str
    raw_payload: dict[str, Any]
    extracted_fields: dict[str, Any]
    country_code: str | None = None
    state_code: str | None = None
    collected_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


@dataclass
class DiscoveryPageResult:
    """Single paginated response returned by a connector fetch_page call."""

    records: list[RawListingRecord]
    raw_response_payload: dict[str, Any]
    page_number: int = 1
    next_cursor: str | None = None
    has_more: bool = False
    metadata: dict[str, Any] = field(default_factory=dict)


class AsyncRateLimiter:
    """Async token-spacing rate limiter honoring per-connector requests-per-second bounds."""

    def __init__(self, rps: float) -> None:
        self._min_interval = 1.0 / max(0.1, float(rps))
        self._lock = asyncio.Lock()
        self._last_call = 0.0

    async def acquire(self) -> None:
        async with self._lock:
            now = time.monotonic()
            wait = self._min_interval - (now - self._last_call)
            if wait > 0:
                await asyncio.sleep(wait)
            self._last_call = time.monotonic()


def validate_public_https_url(url: str) -> str:
    """Reject non-HTTP(S) schemes and private/loopback SSRF destinations for live requests."""
    parsed = urlparse(url.strip())
    if parsed.scheme.lower() not in ("http", "https") or not parsed.hostname:
        raise SSRFSecurityError(f"Invalid external URL scheme or host: {url!r}")

    hostname = parsed.hostname.lower()
    if hostname in ("localhost", "127.0.0.1", "::1") or hostname.endswith(".local"):
        raise SSRFSecurityError(f"Blocked loopback/local URL target: {hostname}")

    try:
        ip_obj = ipaddress.ip_address(hostname)
        if not ip_obj.is_global:
            raise SSRFSecurityError(f"Blocked non-public IP address target: {hostname}")
        return url
    except ValueError:
        pass

    try:
        resolved = socket.getaddrinfo(hostname, None, type=socket.SOCK_STREAM)
    except OSError:
        return url

    for _fam, _type, _proto, _canon, sockaddr in resolved:
        ip_str = str(sockaddr[0])
        try:
            addr = ipaddress.ip_address(ip_str)
        except ValueError:
            continue
        if not addr.is_global:
            raise SSRFSecurityError(
                f"Hostname {hostname!r} resolved to non-public address {ip_str}"
            )
    return url


class BaseDiscoveryConnector(ABC):
    """Common asynchronous interface implemented by every Stage 1 source connector."""

    def __init__(self, metadata: ConnectorMetadata) -> None:
        self._metadata = metadata
        self._rate_limiter = AsyncRateLimiter(metadata.rate_limit_rps)

    @property
    def metadata(self) -> ConnectorMetadata:
        return self._metadata

    async def throttle(self) -> None:
        """Apply connector-level rate limiting prior to upstream access."""
        await self._rate_limiter.acquire()

    @abstractmethod
    async def validate_access(
        self,
        query: DiscoverySearchQuery,
        *,
        settings: PlatformSettings,
    ) -> None:
        """Verify mode, credentials, and authorization before performing collection."""

    @abstractmethod
    async def fetch_page(
        self,
        query: DiscoverySearchQuery,
        *,
        settings: PlatformSettings,
    ) -> DiscoveryPageResult:
        """Collect one paginated batch of source-specific records cleanly."""

    async def close(self) -> None:
        """Release underlying HTTP or transport resources cleanly."""
        return None
