"""
Permitted SearXNG meta-search client for Stage 2 company website discovery.
Adapted from dev/roshan `packages/integrations/searxng/client.py`, hardened
to use DataExtraction's canonical SSRF guard (`packages.infrastructure.ssrf.is_safe_url`)
and credential redaction (`packages.infrastructure.log_redaction.redact_text`).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import List, Optional

import httpx

from packages.infrastructure.log_redaction import redact_text
from packages.infrastructure.ssrf import is_safe_url


@dataclass(frozen=True)
class SearXNGSearchHit:
    """Normalized public web search hit returned by SearXNG."""

    url: str
    title: str
    content: str
    engine: Optional[str] = None


class SearXNGError(RuntimeError):
    """Raised when SearXNG search fails or returns an HTTP error."""

    def __init__(self, message: str, *, status_code: Optional[int] = None, retryable: bool = True):
        super().__init__(message)
        self.status_code = status_code
        self.retryable = retryable


class SearXNGClient:
    """Async wrapper for the local/approved SearXNG discovery service."""

    def __init__(
        self,
        base_url: Optional[str] = None,
        *,
        timeout_seconds: float = 10.0,
        http_transport: Optional[httpx.AsyncBaseTransport] = None,
    ) -> None:
        self.base_url = (base_url or os.getenv("SEARXNG_BASE_URL", "")).strip().rstrip("/")
        self.timeout_seconds = timeout_seconds
        self._transport = http_transport

    @property
    def configured(self) -> bool:
        return bool(self.base_url)

    async def search(
        self,
        query: str,
        *,
        limit: int = 8,
        categories: str = "general",
        language: Optional[str] = None,
        client: Optional[httpx.AsyncClient] = None,
        check_dns: bool = True,
    ) -> List[SearXNGSearchHit]:
        """Search permitted indexes via SearXNG JSON API and filter via canonical SSRF guard."""
        if not self.base_url:
            raise SearXNGError("SEARXNG_BASE_URL is not configured", retryable=False)

        cleaned_query = query.strip()
        if not cleaned_query:
            return []

        params = {
            "q": cleaned_query,
            "format": "json",
            "categories": categories,
        }
        engines_cfg = os.getenv("SEARXNG_ENGINES", "").strip()
        if engines_cfg:
            params["engines"] = engines_cfg
        if language and language.strip():
            params["language"] = language.strip().lower()

        async def _do_get(http_client: httpx.AsyncClient) -> httpx.Response:
            return await http_client.get(f"{self.base_url}/search", params=params)

        try:
            if client is not None:
                resp = await _do_get(client)
            else:
                async with httpx.AsyncClient(timeout=self.timeout_seconds, transport=self._transport) as own_client:
                    resp = await _do_get(own_client)
        except httpx.HTTPError as exc:
            raise SearXNGError(
                f"SearXNG search failed: {redact_text(str(exc))}",
                retryable=True,
            ) from exc

        if resp.status_code >= 400:
            raise SearXNGError(
                f"SearXNG returned HTTP {resp.status_code}",
                status_code=resp.status_code,
                retryable=resp.status_code >= 500,
            )

        payload = resp.json()
        hits: List[SearXNGSearchHit] = []
        for item in payload.get("results", []):
            raw_url = str(item.get("url") or "").strip()
            if not raw_url:
                continue
            safe, _reason = is_safe_url(raw_url, check_dns=check_dns)
            if not safe:
                continue
            engines = item.get("engines")
            primary_engine = (
                str(engines[0])
                if isinstance(engines, list) and engines
                else item.get("engine")
            )
            hits.append(
                SearXNGSearchHit(
                    url=raw_url,
                    title=str(item.get("title") or "").strip(),
                    content=str(item.get("content") or "").strip(),
                    engine=str(primary_engine) if primary_engine else None,
                )
            )
            if len(hits) >= limit:
                break
        return hits


__all__ = ["SearXNGClient", "SearXNGSearchHit", "SearXNGError"]
