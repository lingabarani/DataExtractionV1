import asyncio
import json
import logging
import urllib.parse
from typing import Any, Dict, Optional, Tuple
import httpx

from ..parser_state import strip_google_xssi_prefix
from ..search import build_search_pb, unwrap_google_redirect_url

logger = logging.getLogger("dataextraction.gmaps.website.discovery")


class WebsiteDiscoverer:
    """Discovers candidate official website URLs via existing URL, SearXNG, or Google Maps RPC."""

    def __init__(self, user_agent: Optional[str] = None, searxng_client: Optional[Any] = None):
        self.user_agent = user_agent or "Mozilla/5.0 (compatible; DataExtractionBot/2.0)"
        self._searxng_client = searxng_client

    async def discover_candidate(
        self,
        business: Dict[str, Any],
        http_client: Optional[httpx.AsyncClient] = None
    ) -> Tuple[Optional[str], str]:
        """
        Returns (candidate_url, discovery_method).
        Rule 1: Reuse existing website if present and SSRF-safe.
        Rule 2: If SearXNG client is configured, query dynamically from Stage 1 fields.
        Rule 3: Fall back to Google Maps search RPC with SSRF & redirect safety.
        """
        from packages.infrastructure.ssrf import is_safe_url

        existing_url = business.get("website")
        if existing_url and str(existing_url).strip():
            cleaned = unwrap_google_redirect_url(str(existing_url).strip())
            if cleaned and is_safe_url(cleaned, check_dns=False)[0]:
                return cleaned, "existing"

        # Rule 2: SearXNG discovery (when configured / injected)
        if self._searxng_client is not None and getattr(self._searxng_client, "configured", False):
            try:
                from services.discovery.src.dataextraction_discovery.adapters.search.query_generator import (
                    generate_discovery_queries,
                )
                for q in generate_discovery_queries(business, max_queries=2):
                    hits = await self._searxng_client.search(q, limit=5)
                    for hit in hits:
                        if hit.url and "linkedin.com" not in hit.url.lower():
                            return hit.url, "searxng"
            except Exception as sx_exc:
                logger.warning("SearXNG discovery fallback error: %s", sx_exc)

        # Candidate missing from local place record -> query Google Maps search RPC
        name = business.get("name")
        address = business.get("address") or business.get("city") or ""
        country_code = (business.get("country_code") or "us").lower()
        lat = business.get("latitude") or 0.0
        lng = business.get("longitude") or 0.0

        if not name:
            return None, "missing_name"

        query_str = f"{name} {address}".strip()
        pb = build_search_pb(lat, lng, span_meters=20000, num_results=5)
        url = f"https://www.google.com/search?tbm=map&authuser=0&hl=en&gl={country_code}&pb={pb}&q={urllib.parse.quote(query_str)}"

        from packages.infrastructure.ssrf import is_safe_url
        safe, reason = is_safe_url(url, check_dns=True)
        if not safe:
            logger.warning("SSRF blocked website discovery request: %s", reason)
            return None, "ssrf_blocked"

        client_provided = http_client is not None
        client = http_client or httpx.AsyncClient(
            headers={"User-Agent": self.user_agent, "Accept": "*/*"},
            timeout=10.0,
            follow_redirects=False,
        )

        try:
            resp = await client.get(url)
            if resp.status_code == 200:
                clean = strip_google_xssi_prefix(resp.text)
                try:
                    data = json.loads(clean)
                    if isinstance(data, list) and len(data) > 0 and len(data[0]) > 1:
                        items = data[0][1]
                        if isinstance(items, list):
                            for entry in items:
                                p = None
                                if isinstance(entry, list) and len(entry) > 14 and isinstance(entry[14], list):
                                    p = entry[14]
                                elif isinstance(entry, list) and len(entry) > 0 and isinstance(entry[0], list):
                                    p = entry[0]

                                if p and len(p) > 7 and isinstance(p[7], list) and len(p[7]) > 0 and p[7][0]:
                                    found_url = unwrap_google_redirect_url(str(p[7][0]).strip())
                                    if found_url and found_url.startswith(("http://", "https://")):
                                        return found_url, "gmaps_search_rpc"
                except Exception:
                    pass
        except Exception:
            pass
        finally:
            if not client_provided:
                await client.aclose()

        return None, "gmaps_rpc_empty"


def build_default_website_discoverer() -> WebsiteDiscoverer:
    """Factory wiring SearXNGClient from SEARXNG_BASE_URL into WebsiteDiscoverer."""
    try:
        from services.discovery.src.dataextraction_discovery.adapters.search.searxng_client import (
            SearXNGClient,
        )
        sx = SearXNGClient()
        return WebsiteDiscoverer(searxng_client=sx if sx.configured else None)
    except Exception:
        return WebsiteDiscoverer()

