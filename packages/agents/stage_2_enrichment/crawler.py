"""SSRF-safe, robots-compliant website crawler for Stage 2 company intelligence."""

from __future__ import annotations

from collections.abc import Sequence
from urllib.parse import urljoin, urlparse
from urllib.robotparser import RobotFileParser

import httpx

from packages.agents.stage_1_discovery.base_connector import validate_public_https_url
from packages.agents.stage_2_enrichment.html_extractor import parse_html_artifact
from packages.agents.stage_2_enrichment.schemas import CrawledPageArtifact
from packages.agents.stage_2_enrichment.website_discovery import (
    extract_registered_domain,
    normalize_candidate_url,
)
from packages.core.exceptions import BlockedAccessError, ConnectorError
from packages.core.logging import get_logger, redact_text

_logger = get_logger("packages.agents.stage_2_enrichment.crawler")

_MAX_HTML_BYTES = 2_000_000
_CRAWLER_USER_AGENT = "DataExtractionB2B-Crawler/1.0"
_ANTI_BOT_MARKERS: tuple[str, ...] = (
    "g-recaptcha",
    "hcaptcha.com",
    "cf-turnstile",
    "verify you are human",
    "checking your browser before accessing",
)


_SUBPAGE_PRIORITY_KEYWORDS: tuple[tuple[str, int], ...] = (
    ("about", 1),
    ("quienes-somos", 1),
    ("nosotros", 1),
    ("company", 1),
    ("products", 2),
    ("productos", 2),
    ("services", 2),
    ("servicios", 2),
    ("contact", 2),
    ("contacto", 2),
    ("leadership", 3),
    ("team", 3),
    ("certifications", 4),
    ("careers", 5),
)


def prioritize_internal_links(links: Sequence[str]) -> list[str]:
    """Order corporate subpages by B2B intelligence value while preserving relative order."""
    def _rank(url: str) -> tuple[int, int]:
        low = url.lower()
        for kw, weight in _SUBPAGE_PRIORITY_KEYWORDS:
            if kw in low:
                return (weight, len(low))
        return (10, len(low))

    return sorted(dict.fromkeys(links), key=_rank)


def _contains_anti_bot_gate(status_code: int, html_lower: str) -> bool:
    if status_code in (401, 403):
        return True
    return any(marker in html_lower for marker in _ANTI_BOT_MARKERS)


class SafeWebsiteCrawler:
    """Bounded corporate website crawler enforcing SSRF checks, robots.txt, and anti-bot refusal."""

    def __init__(
        self,
        *,
        http_transport: httpx.AsyncBaseTransport | None = None,
        timeout_seconds: float = 10.0,
        respect_robots: bool = True,
        max_subpages: int = 2,
    ) -> None:
        self._transport = http_transport
        self._timeout = timeout_seconds
        self._respect_robots = respect_robots
        self._max_subpages = max_subpages

    async def _check_robots(self, client: httpx.AsyncClient, target_url: str) -> bool:
        if not self._respect_robots:
            return True
        parsed = urlparse(target_url)
        robots_url = validate_public_https_url(f"{parsed.scheme}://{parsed.netloc}/robots.txt")
        try:
            resp = await client.get(robots_url)
        except httpx.HTTPError:
            return True
        if resp.status_code != 200:
            return True

        parser = RobotFileParser()
        parser.parse(resp.text.splitlines())
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"
        return parser.can_fetch(_CRAWLER_USER_AGENT, path)

    async def _safe_get(
        self,
        client: httpx.AsyncClient,
        url: str,
        *,
        max_redirects: int = 3,
    ) -> tuple[str, httpx.Response]:
        current = validate_public_https_url(normalize_candidate_url(url))
        for _ in range(max_redirects + 1):
            validate_public_https_url(current)
            try:
                resp = await client.get(current)
            except httpx.HTTPError as exc:
                raise ConnectorError(
                    f"Website crawl HTTP error on {current}: {redact_text(str(exc))}",
                    source_name=extract_registered_domain(current),
                    retryable=True,
                ) from exc

            if resp.status_code in (301, 302, 303, 307, 308):
                loc = resp.headers.get("location")
                if not loc:
                    raise ConnectorError(
                        f"Redirect without Location header from {current}",
                        source_name=extract_registered_domain(current),
                        status_code=resp.status_code,
                        retryable=False,
                    )
                current = validate_public_https_url(urljoin(current, loc))
                continue
            return current, resp

        raise ConnectorError(
            f"Exceeded redirect limit ({max_redirects}) crawling {url}",
            source_name=extract_registered_domain(url),
            retryable=False,
        )

    async def crawl_company_site(
        self,
        url: str,
        *,
        max_subpages: int | None = None,
    ) -> list[CrawledPageArtifact]:
        """Safely crawl primary URL plus up to max_subpages prioritized corporate subpages."""
        subpage_limit = self._max_subpages if max_subpages is None else max(0, int(max_subpages))
        target = normalize_candidate_url(url)
        domain = extract_registered_domain(target)

        async with httpx.AsyncClient(
            timeout=self._timeout,
            follow_redirects=False,
            transport=self._transport,
            headers={"User-Agent": _CRAWLER_USER_AGENT, "Accept": "text/html,application/xhtml+xml"},
        ) as client:
            robots_ok = await self._check_robots(client, target)
            if not robots_ok:
                raise BlockedAccessError(
                    f"Crawling disallowed by robots.txt on {target}",
                    source_name=domain,
                )

            final_url, resp = await self._safe_get(client, target)
            raw_html = resp.text[:_MAX_HTML_BYTES]
            if _contains_anti_bot_gate(resp.status_code, raw_html.lower()):
                raise BlockedAccessError(
                    f"Target website {domain} presented an auth/anti-bot/CAPTCHA gate (HTTP {resp.status_code})",
                    source_name=domain,
                    status_code=resp.status_code,
                )
            if resp.status_code >= 400:
                raise ConnectorError(
                    f"HTTP {resp.status_code} crawling {domain}",
                    source_name=domain,
                    status_code=resp.status_code,
                    retryable=resp.status_code >= 500 or resp.status_code == 429,
                )

            primary_artifact = parse_html_artifact(
                url=target,
                final_url=final_url,
                http_status=resp.status_code,
                content_type=resp.headers.get("content-type"),
                html=raw_html,
                headers=dict(resp.headers),
                robots_allowed=True,
            )
            artifacts = [primary_artifact]

            for sub_url in prioritize_internal_links(primary_artifact.internal_links)[:subpage_limit]:
                if not await self._check_robots(client, sub_url):
                    continue
                try:
                    sub_final, sub_resp = await self._safe_get(client, sub_url)
                except Exception:
                    continue
                if sub_resp.status_code >= 400:
                    continue
                sub_html = sub_resp.text[:_MAX_HTML_BYTES]
                if _contains_anti_bot_gate(sub_resp.status_code, sub_html.lower()):
                    continue
                artifacts.append(
                    parse_html_artifact(
                        url=sub_url,
                        final_url=sub_final,
                        http_status=sub_resp.status_code,
                        content_type=sub_resp.headers.get("content-type"),
                        html=sub_html,
                        headers=dict(sub_resp.headers),
                        robots_allowed=True,
                    )
                )

        _logger.info(
            "Safely crawled corporate pages",
            extra={"metadata": {"domain": domain, "pages_crawled": len(artifacts)}},
        )
        return artifacts
