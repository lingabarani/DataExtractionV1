"""Website discovery, domain normalization, and redirect-safe live verification."""

from __future__ import annotations

from typing import Any
from urllib.parse import urljoin, urlparse, urlunparse

import httpx
import tldextract

from packages.agents.stage_1_discovery.base_connector import validate_public_https_url
from packages.agents.stage_2_enrichment.schemas import WebsiteDiscoveryCandidate
from packages.core.exceptions import SSRFSecurityError
from packages.integrations.searxng import SearXNGClient

# Bundled suffix list avoids runtime outbound fetches inside offline/sandboxed tests.
_TLD_EXTRACTOR = tldextract.TLDExtract(suffix_list_urls=())

_NON_COMPANY_DOMAINS: frozenset[str] = frozenset(
    {
        "facebook.com",
        "instagram.com",
        "linkedin.com",
        "twitter.com",
        "x.com",
        "youtube.com",
        "yelp.com",
        "yellowpages.com",
        "bbb.org",
        "bloomberg.com",
        "wikipedia.org",
        "sec.gov",
        "maps.google.com",
        "google.com",
    }
)


def extract_registered_domain(url_or_host: str) -> str:
    """Extract normalized registered root domain (e.g. 'acme.com') via tldextract."""
    raw = url_or_host.strip()
    if not raw:
        return ""
    parsed = _TLD_EXTRACTOR(raw)
    if parsed.domain and parsed.suffix:
        return f"{parsed.domain}.{parsed.suffix}".lower()
    host = (urlparse(raw).hostname or raw).lower().removeprefix("www.")
    return host


def normalize_candidate_url(raw_url: str) -> str:
    """Normalize website scheme and validate against SSRF restrictions."""
    cleaned = raw_url.strip()
    if not cleaned:
        raise SSRFSecurityError("Empty URL")
    if "://" not in cleaned:
        cleaned = f"https://{cleaned}"
    validated = validate_public_https_url(cleaned)
    parsed = urlparse(validated)
    normalized_path = parsed.path or "/"
    return urlunparse((parsed.scheme.lower(), parsed.netloc.lower(), normalized_path, "", "", ""))


def extract_website_from_raw_payload(payload: dict[str, Any]) -> str | None:
    """Read website candidate from Stage 1 RawObservation payload_json cleanly."""
    extracted = payload.get("extracted") or {}
    raw = payload.get("raw") or {}
    for container in (extracted, raw, payload):
        if isinstance(container, dict):
            for key in ("website", "websiteUri", "Sitio_internet", "url", "homepage"):
                val = container.get(key)
                if isinstance(val, str) and val.strip():
                    return val.strip()
    return None


def _score_search_hit(company_name: str, url: str, title: str) -> float:
    domain = extract_registered_domain(url)
    if not domain or domain in _NON_COMPANY_DOMAINS:
        return 0.0
    tokens = [
        tok
        for tok in "".join(ch if ch.isalnum() else " " for ch in company_name.lower()).split()
        if len(tok) >= 3 and tok not in {"inc", "llc", "corp", "ltd", "sa", "cv", "sc", "the", "and"}
    ]
    domain_root = domain.split(".", 1)[0]
    matches = sum(1 for tok in tokens if tok in domain_root or tok in title.lower())
    base = 0.55 if tokens and matches > 0 else 0.35
    return min(0.9, base + 0.1 * matches)


class WebsiteDiscoveryService:
    """Discovers and verifies corporate websites cleanly with SSRF redirect protection."""

    def __init__(
        self,
        *,
        searxng_client: SearXNGClient | None = None,
        http_transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._searxng = searxng_client
        self._transport = http_transport

    async def verify_website(
        self,
        url: str,
        *,
        max_redirects: int = 3,
        timeout_seconds: float = 8.0,
    ) -> tuple[bool, str, int | None]:
        """Verify live website reachability while SSRF-checking every redirect hop."""
        current_url = normalize_candidate_url(url)
        async with httpx.AsyncClient(
            timeout=timeout_seconds,
            follow_redirects=False,
            transport=self._transport,
            headers={"User-Agent": "DataExtractionB2B-Verifier/1.0"},
        ) as client:
            for _ in range(max_redirects + 1):
                validate_public_https_url(current_url)
                try:
                    resp = await client.head(current_url)
                    if resp.status_code == 405:
                        resp = await client.get(current_url)
                except httpx.HTTPError:
                    return False, current_url, None

                if resp.status_code in (301, 302, 303, 307, 308):
                    location = resp.headers.get("location")
                    if not location:
                        return False, current_url, resp.status_code
                    current_url = validate_public_https_url(urljoin(current_url, location))
                    continue

                verified = 200 <= resp.status_code < 400
                return verified, current_url, resp.status_code

        return False, current_url, None

    async def discover_for_observation(
        self,
        *,
        company_name: str | None,
        city: str | None = None,
        state_code: str | None = None,
        raw_payload: dict[str, Any],
        verify: bool = True,
    ) -> WebsiteDiscoveryCandidate | None:
        """Discover corporate domain from Stage 1 payload first, then SearXNG fallback."""
        raw_url = extract_website_from_raw_payload(raw_payload)
        if raw_url:
            normalized = normalize_candidate_url(raw_url)
            domain = extract_registered_domain(normalized)
            if domain and domain not in _NON_COMPANY_DOMAINS:
                verified = False
                final_url = normalized
                status_code: int | None = None
                if verify:
                    verified, final_url, status_code = await self.verify_website(normalized)
                return WebsiteDiscoveryCandidate(
                    url=final_url,
                    domain=extract_registered_domain(final_url) or domain,
                    discovery_method="raw_observation",
                    verified=verified,
                    http_status=status_code,
                    confidence=0.95 if verified else 0.72,
                )

        if self._searxng is None or not (company_name and company_name.strip()):
            return None

        query_terms = [company_name.strip()]
        if city:
            query_terms.append(city.strip())
        if state_code:
            query_terms.append(state_code.strip())
        hits = await self._searxng.search(" ".join(query_terms), limit=6)

        best: tuple[float, WebsiteDiscoveryCandidate] | None = None
        for hit in hits:
            score = _score_search_hit(company_name, hit.url, hit.title)
            if score <= 0:
                continue
            normalized = normalize_candidate_url(hit.url)
            parsed = urlparse(normalized)
            root_url = f"{parsed.scheme}://{parsed.netloc}/"
            domain = extract_registered_domain(root_url)
            candidate = WebsiteDiscoveryCandidate(
                url=root_url,
                domain=domain,
                discovery_method="searxng",
                verified=False,
                confidence=round(score, 3),
            )
            if best is None or score > best[0]:
                best = (score, candidate)

        if best is None:
            return None

        candidate = best[1]
        if verify:
            verified, final_url, status_code = await self.verify_website(candidate.url)
            return WebsiteDiscoveryCandidate(
                url=final_url,
                domain=extract_registered_domain(final_url) or candidate.domain,
                discovery_method="searxng",
                verified=verified,
                http_status=status_code,
                confidence=min(0.9, candidate.confidence + 0.15) if verified else candidate.confidence,
            )
        return candidate
