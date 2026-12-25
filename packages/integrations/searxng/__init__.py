"""
Permitted SearXNG meta-search client for Stage 2 company website discovery.
Adapted from dev/roshan `packages/integrations/searxng/client.py`, hardened
to use DataExtraction's canonical SSRF guard (`packages.infrastructure.ssrf.is_safe_url`)
and credential redaction (`packages.infrastructure.log_redaction.redact_text`).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import List, Optional
from urllib.parse import urlsplit

from packages.infrastructure.config_manager import config_manager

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
        timeout_seconds: Optional[float] = None,
        http_transport: Optional[httpx.AsyncBaseTransport] = None,
        config=config_manager,
    ) -> None:
        self.config = config
        self.base_url = (base_url if base_url is not None else str(config.get("SEARXNG_BASE_URL", ""))).strip().rstrip("/")
        self.timeout_seconds = float(timeout_seconds if timeout_seconds is not None else config.get("SEARXNG_TIMEOUT_SECONDS", 10.0))
        if not 0.1 <= self.timeout_seconds <= 120:
            raise ValueError("Invalid SearXNG timeout")
        if self.base_url:
            parts = urlsplit(self.base_url)
            if parts.scheme not in ("http", "https") or not parts.hostname or parts.username or parts.password or parts.query or parts.fragment:
                raise ValueError("Invalid configured SearXNG endpoint")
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

        if not 1 <= limit <= 100 or len(query) > 2000:
            raise ValueError("SearXNG query or result limit exceeds bounds")
        cleaned_query = query.strip()
        if not cleaned_query:
            return []

        params = {
            "q": cleaned_query,
            "format": "json",
            "categories": categories,
        }
        engines_cfg = str(self.config.get("SEARXNG_ENGINES", "")).strip()
        if engines_cfg:
            params["engines"] = engines_cfg
        if language and language.strip():
            params["language"] = language.strip().lower()

        async def _do_get(http_client: httpx.AsyncClient) -> httpx.Response:
            return await http_client.get(f"{self.base_url}/search", params=params, follow_redirects=False)

        try:
            if client is not None:
                resp = await _do_get(client)
            else:
                async with httpx.AsyncClient(timeout=self.timeout_seconds, transport=self._transport, trust_env=False) as own_client:
                    resp = await _do_get(own_client)
        except httpx.HTTPError as exc:
            raise SearXNGError(
                f"SearXNG search failed: {redact_text(str(exc))}",
                retryable=True,
            ) from exc

        if resp.status_code != 200:
            raise SearXNGError(
                f"SearXNG returned HTTP {resp.status_code}",
                status_code=resp.status_code,
                retryable=resp.status_code == 429 or resp.status_code >= 500,
            )

        try:
            payload = resp.json()
            if not isinstance(payload, dict) or not isinstance(payload.get("results"), list):
                raise ValueError("Malformed search response")
        except (ValueError, TypeError) as exc:
            raise SearXNGError("SearXNG returned invalid JSON response") from exc
        if not payload["results"] and payload.get("unresponsive_engines"):
            raise SearXNGError("SearXNG upstream engines unavailable")
        hits: List[SearXNGSearchHit] = []
        for item in payload["results"]:
            if not isinstance(item, dict):
                continue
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
