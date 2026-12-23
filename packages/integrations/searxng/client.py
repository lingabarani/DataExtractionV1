"""Permitted SearXNG meta-search client for Stage 2 company website discovery."""

from __future__ import annotations

from dataclasses import dataclass

import httpx

from packages.agents.stage_1_discovery.base_connector import validate_public_https_url
from packages.core.config import PlatformSettings, get_settings
from packages.core.exceptions import ConnectorError, SSRFSecurityError
from packages.core.logging import redact_text


@dataclass(frozen=True)
class SearXNGSearchHit:
    """Normalized public web search hit returned by SearXNG."""

    url: str
    title: str
    content: str
    engine: str | None = None


class SearXNGClient:
    """Async wrapper for the local SearXNG discovery service."""

    def __init__(
        self,
        settings: PlatformSettings | None = None,
        *,
        http_transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._settings = settings or get_settings()
        self.base_url = self._settings.searxng_base_url.rstrip("/")
        self._transport = http_transport

    async def search(
        self,
        query: str,
        *,
        limit: int = 8,
        categories: str = "general",
        language: str | None = None,
        client: httpx.AsyncClient | None = None,
    ) -> list[SearXNGSearchHit]:
        """Search permitted indexes via SearXNG JSON API and return safe public URLs."""
        cleaned_query = query.strip()
        if not cleaned_query:
            return []

        params: dict[str, str] = {
            "q": cleaned_query,
            "format": "json",
            "categories": categories,
        }
        if language and language.strip():
            params["language"] = language.strip().lower()

        async def _do_get(http_client: httpx.AsyncClient) -> httpx.Response:
            return await http_client.get(f"{self.base_url}/search", params=params)

        try:
            if client is not None:
                resp = await _do_get(client)
            else:
                async with httpx.AsyncClient(timeout=10.0, transport=self._transport) as own_client:
                    resp = await _do_get(own_client)
        except httpx.HTTPError as exc:
            raise ConnectorError(
                f"SearXNG search failed: {redact_text(str(exc))}",
                source_name="searxng",
                retryable=True,
            ) from exc

        if resp.status_code >= 400:
            raise ConnectorError(
                f"SearXNG returned HTTP {resp.status_code}",
                source_name="searxng",
                status_code=resp.status_code,
                retryable=resp.status_code >= 500,
            )

        payload = resp.json()
        hits: list[SearXNGSearchHit] = []
        for item in payload.get("results", []):
            raw_url = str(item.get("url") or "").strip()
            if not raw_url:
                continue
            try:
                safe_url = validate_public_https_url(raw_url)
            except SSRFSecurityError:
                continue
            engines = item.get("engines")
            primary_engine = str(engines[0]) if isinstance(engines, list) and engines else item.get("engine")
            hits.append(
                SearXNGSearchHit(
                    url=safe_url,
                    title=str(item.get("title") or "").strip(),
                    content=str(item.get("content") or "").strip(),
                    engine=str(primary_engine) if primary_engine else None,
                )
            )
            if len(hits) >= limit:
                break
        return hits
