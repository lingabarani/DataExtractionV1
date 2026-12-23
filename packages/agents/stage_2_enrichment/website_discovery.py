"""Website discovery, domain normalization, and redirect-safe live verification."""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any
from urllib.parse import urljoin, urlparse, urlunparse

import httpx
import tldextract

from packages.agents.stage_1_discovery.base_connector import validate_public_https_url
from packages.agents.stage_2_enrichment.schemas import WebsiteDiscoveryCandidate
from packages.core.exceptions import SSRFSecurityError
from packages.integrations.searxng import SearXNGClient

if TYPE_CHECKING:
    from packages.database.models.enrichment import Stage2SearchResult

# Bundled suffix list avoids runtime outbound fetches inside offline/sandboxed tests.
_TLD_EXTRACTOR = tldextract.TLDExtract(suffix_list_urls=())

_SOCIAL_DOMAINS: frozenset[str] = frozenset(
    {
        "facebook.com",
        "instagram.com",
        "linkedin.com",
        "twitter.com",
        "x.com",
        "youtube.com",
        "tiktok.com",
        "pinterest.com",
        "reddit.com",
        "threads.net",
    }
)

_DIRECTORY_DOMAINS: frozenset[str] = frozenset(
    {
        "yelp.com",
        "yelp.com.mx",
        "yellowpages.com",
        "seccionamarilla.com.mx",
        "paginasamarillas.com",
        "paginasamarillas.com.mx",
        "bbb.org",
        "bloomberg.com",
        "wikipedia.org",
        "sec.gov",
        "gob.mx",
        "siem.gob.mx",
        "opencorporates.com",
        "crunchbase.com",
        "manta.com",
        "dnb.com",
        "kompass.com",
        "tripadvisor.com",
        "tripadvisor.com.mx",
        "foursquare.com",
        "maps.google.com",
        "google.com",
        "indeed.com",
        "glassdoor.com",
        "occ.com.mx",
        "computrabajo.com",
        "greenhouse.io",
        "lever.co",
        "reuters.com",
        "apnews.com",
        "prnewswire.com",
        "businesswire.com",
        "globenewswire.com",
        "forbes.com",
        "doctoralia.com.mx",
        "healthgrades.com",
        "zocdoc.com",
        "vitals.com",
        "mapquest.com",
    }
)

_NON_COMPANY_DOMAINS: frozenset[str] = _SOCIAL_DOMAINS | _DIRECTORY_DOMAINS

_STOP_TOKENS: frozenset[str] = frozenset(
    {
        "inc",
        "llc",
        "corp",
        "ltd",
        "sa",
        "cv",
        "sc",
        "srl",
        "the",
        "and",
        "de",
        "del",
        "las",
        "los",
        "la",
        "el",
        "en",
        "para",
        "con",
        "por",
        "una",
        "uno",
        "domicilio",
        "servicios",
        "services",
        "company",
        "group",
    }
)


def is_third_party_domain(domain: str) -> bool:
    """Return True when domain belongs to a known social, directory, registry, or gov host."""
    dom = (domain or "").strip().lower().lstrip(".")
    if not dom:
        return True
    if dom in _NON_COMPANY_DOMAINS:
        return True
    if dom.endswith(".gov") or dom.endswith(".gob.mx") or dom.endswith(".edu"):
        return True
    return any(dom.endswith(f".{blocked}") for blocked in _NON_COMPANY_DOMAINS)


def _company_tokens(company_name: str) -> list[str]:
    return [
        tok
        for tok in "".join(ch if ch.isalnum() else " " for ch in company_name.lower()).split()
        if len(tok) >= 3 and tok not in _STOP_TOKENS
    ]


def verify_company_identity(
    company_name: str | None,
    *,
    domain: str,
    title: str | None = None,
    text_content: str = "",
    json_ld: Sequence[dict[str, object]] | None = None,
) -> tuple[bool, str]:
    """Require positive company identity evidence before marking a website as verified."""
    if is_third_party_domain(domain):
        return False, "third_party_domain_excluded"
    if not company_name or not company_name.strip():
        return False, "missing_company_name"

    tokens = _company_tokens(company_name)
    if not tokens:
        return False, "no_distinctive_company_tokens"

    domain_root = domain.lower().split(".", 1)[0]
    domain_matches = [tok for tok in tokens if tok in domain_root]
    if domain_matches:
        return True, f"domain_token_match:{','.join(domain_matches[:3])}"

    # Check concatenated initials or full slug match in domain
    joined_tokens = "".join(tokens)
    if len(joined_tokens) >= 4 and joined_tokens in domain_root:
        return True, "domain_slug_match"

    # Otherwise require strong name/token match in page title, JSON-LD name, or visible text
    json_ld_names = " ".join(str(b.get("name") or "") for b in (json_ld or []))
    evidence_text = f"{title or ''} {json_ld_names} {text_content[:1500]}".lower()
    if company_name.strip().lower() in evidence_text:
        return True, "exact_company_name_in_page"

    text_matches = [tok for tok in tokens if tok in evidence_text]
    required = min(2, len(tokens))
    if len(text_matches) >= required:
        return True, f"page_token_match:{','.join(text_matches[:3])}"

    return False, "no_company_identity_match"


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


def _unwrap_google_redirect(raw_url: str) -> str:
    cleaned = raw_url.strip()
    if cleaned.startswith("/url?") or "google.com/url?" in cleaned:
        from urllib.parse import parse_qs

        qs = parse_qs(urlparse(cleaned).query)
        target = (qs.get("q") or qs.get("url") or [None])[0]
        if isinstance(target, str) and target.strip():
            return target.strip()
    return cleaned


def normalize_candidate_url(raw_url: str) -> str:
    """Normalize website scheme and validate against SSRF restrictions."""
    cleaned = _unwrap_google_redirect(raw_url)
    if not cleaned:
        raise SSRFSecurityError("Empty URL")
    low = cleaned.lower()
    if low.startswith(("javascript:", "data:", "vbscript:", "mailto:", "tel:", "file:", "ftp:")):
        raise SSRFSecurityError(f"Unsupported URL scheme in {cleaned[:40]}")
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
                    return _unwrap_google_redirect(val)
    return None


def _score_search_hit(company_name: str, url: str, title: str, snippet: str = "") -> float:
    domain = extract_registered_domain(url)
    if not domain or is_third_party_domain(domain):
        return 0.0
    tokens = _company_tokens(company_name)
    if not tokens:
        return 0.0
    domain_root = domain.split(".", 1)[0]
    domain_matches = sum(1 for tok in tokens if tok in domain_root)
    text_blob = f"{title} {snippet}".lower()
    text_matches = sum(1 for tok in tokens if tok in text_blob)
    if domain_matches == 0 and text_matches < min(2, len(tokens)):
        return 0.0
    base = 0.6 if domain_matches > 0 else 0.45
    return min(0.92, base + 0.1 * (domain_matches + text_matches))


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
            if domain and not is_third_party_domain(domain):
                accessible = False
                final_url = normalized
                status_code: int | None = None
                if verify:
                    accessible, final_url, status_code = await self.verify_website(normalized)
                final_domain = extract_registered_domain(final_url) or domain
                if is_third_party_domain(final_domain):
                    return None
                verified = accessible
                return WebsiteDiscoveryCandidate(
                    url=final_url,
                    domain=final_domain,
                    discovery_method="raw_observation",
                    verified=verified,
                    accessible=accessible,
                    identity_verified=True,
                    identity_evidence="stage1_raw_payload",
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

        best: tuple[float, WebsiteDiscoveryCandidate, str] | None = None
        for hit in hits:
            score = _score_search_hit(company_name, hit.url, hit.title, hit.content)
            if score <= 0:
                continue
            normalized = normalize_candidate_url(hit.url)
            parsed = urlparse(normalized)
            root_url = f"{parsed.scheme}://{parsed.netloc}/"
            domain = extract_registered_domain(root_url)
            if is_third_party_domain(domain):
                continue
            id_ok, id_reason = verify_company_identity(
                company_name, domain=domain, title=hit.title, text_content=hit.content
            )
            if not id_ok:
                continue
            candidate = WebsiteDiscoveryCandidate(
                url=root_url,
                domain=domain,
                discovery_method="searxng",
                verified=False,
                accessible=False,
                identity_verified=True,
                identity_evidence=id_reason,
                confidence=round(score, 3),
            )
            if best is None or score > best[0]:
                best = (score, candidate, id_reason)

        if best is None:
            return None

        candidate = best[1]
        if verify:
            accessible, final_url, status_code = await self.verify_website(candidate.url)
            final_domain = extract_registered_domain(final_url) or candidate.domain
            if is_third_party_domain(final_domain):
                return None
            verified = accessible and candidate.identity_verified
            return WebsiteDiscoveryCandidate(
                url=final_url,
                domain=final_domain,
                discovery_method="searxng",
                verified=verified,
                accessible=accessible,
                identity_verified=candidate.identity_verified,
                identity_evidence=candidate.identity_evidence,
                http_status=status_code,
                confidence=min(0.9, candidate.confidence + 0.15) if verified else candidate.confidence,
            )
        return candidate

    async def discover_from_search_results(
        self,
        *,
        company_name: str | None,
        raw_payload: dict[str, Any],
        search_results: Sequence[Stage2SearchResult],
        verify: bool = True,
    ) -> WebsiteDiscoveryCandidate | None:
        """Select and verify official website from Stage 1 raw payload or multi-query SearXNG hits."""
        raw_url = extract_website_from_raw_payload(raw_payload)
        if raw_url:
            normalized = normalize_candidate_url(raw_url)
            domain = extract_registered_domain(normalized)
            if domain and not is_third_party_domain(domain):
                accessible = False
                final_url = normalized
                status_code: int | None = None
                if verify:
                    accessible, final_url, status_code = await self.verify_website(normalized)
                final_domain = extract_registered_domain(final_url) or domain
                if is_third_party_domain(final_domain):
                    return None
                return WebsiteDiscoveryCandidate(
                    url=final_url,
                    domain=final_domain,
                    discovery_method="raw_observation",
                    verified=accessible,
                    accessible=accessible,
                    identity_verified=True,
                    identity_evidence="stage1_raw_payload",
                    http_status=status_code,
                    confidence=0.95 if accessible else 0.72,
                )

        if not (company_name and company_name.strip()):
            return None

        best: tuple[float, WebsiteDiscoveryCandidate] | None = None
        for hit in search_results:
            if hit.result_class != "official_website":
                continue
            score = _score_search_hit(company_name, hit.normalized_url, hit.title, hit.snippet)
            if score <= 0:
                continue
            normalized = normalize_candidate_url(hit.normalized_url)
            parsed = urlparse(normalized)
            root_url = f"{parsed.scheme}://{parsed.netloc}/"
            domain = extract_registered_domain(root_url)
            if is_third_party_domain(domain):
                continue
            id_ok, id_reason = verify_company_identity(
                company_name, domain=domain, title=hit.title, text_content=hit.snippet
            )
            if not id_ok:
                continue
            candidate = WebsiteDiscoveryCandidate(
                url=root_url,
                domain=domain,
                discovery_method="searxng",
                verified=bool(hit.http_verified),
                accessible=bool(hit.http_verified),
                identity_verified=True,
                identity_evidence=id_reason,
                confidence=round(score, 3),
            )
            if best is None or score > best[0]:
                best = (score, candidate)

        if best is None:
            return None

        candidate = best[1]
        if verify:
            accessible, final_url, status_code = await self.verify_website(candidate.url)
            final_domain = extract_registered_domain(final_url) or candidate.domain
            if is_third_party_domain(final_domain):
                return None
            verified = accessible and candidate.identity_verified
            return WebsiteDiscoveryCandidate(
                url=final_url,
                domain=final_domain,
                discovery_method="searxng",
                verified=verified,
                accessible=accessible,
                identity_verified=candidate.identity_verified,
                identity_evidence=candidate.identity_evidence,
                http_status=status_code,
                confidence=min(0.92, candidate.confidence + 0.15) if verified else candidate.confidence,
            )
        return candidate
