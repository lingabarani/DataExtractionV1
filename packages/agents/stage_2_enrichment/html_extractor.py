"""BeautifulSoup + lxml HTML parser, tech-stack detector, and contact/leadership cue extractor."""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup

from packages.agents.stage_2_enrichment.schemas import (
    BusinessContactCue,
    CrawledPageArtifact,
    LeadershipCue,
)
from packages.agents.stage_2_enrichment.website_discovery import extract_registered_domain

_EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b")
_PHONE_RE = re.compile(r"(?:\+?1[\s.-]?|\+?52[\s.-]?)?\(?\d{2,3}\)?[\s.-]?\d{3,4}[\s.-]?\d{4}")
_IGNORED_EMAIL_DOMAINS: frozenset[str] = frozenset({"example.invalid", "sentry.io", "wixpress.com"})
_IGNORED_EMAIL_EXTS: tuple[str, ...] = (".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp")
_SUBPAGE_KEYWORDS: tuple[str, ...] = ("about", "company", "contact", "team", "leadership", "nosotros", "contacto")

_TECH_SIGNATURES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("Next.js", ("_next/static", "__NEXT_DATA__")),
    ("React", ("react", "react-dom")),
    ("WordPress", ("wp-content/", "wp-includes/", "wordpress")),
    ("Shopify", ("cdn.shopify.com", "shopify")),
    ("HubSpot", ("js.hs-scripts.com", "hubspot")),
    ("Stripe", ("js.stripe.com", "stripe")),
    ("Google Analytics", ("googletagmanager.com", "gtag/js", "google-analytics.com")),
    ("Cloudflare", ("cf-ray", "cloudflare")),
    ("Salesforce", ("force.com", "salesforce", "pardot")),
    ("Tailwind CSS", ("tailwind",)),
)


def extract_technology_stack(
    *,
    html: str,
    headers: dict[str, str] | None = None,
    script_sources: list[str] | None = None,
) -> list[str]:
    """Detect deterministic web technology cues from HTML, script URLs, and response headers."""
    haystack_parts = [html.lower()]
    if script_sources:
        haystack_parts.extend(src.lower() for src in script_sources)
    if headers:
        for k, v in headers.items():
            haystack_parts.append(f"{k.lower()}: {v.lower()}")
    combined = "\n".join(haystack_parts)

    detected: list[str] = []
    for tech_name, markers in _TECH_SIGNATURES:
        if any(marker in combined for marker in markers):
            detected.append(tech_name)
    return detected


def extract_business_contacts_from_html(
    soup: BeautifulSoup,
    *,
    page_url: str,
    domain: str,
    visible_text: str,
) -> list[BusinessContactCue]:
    """Extract authorized public business contact channels (corporate emails, phones, social)."""
    cues: list[BusinessContactCue] = []
    seen: set[tuple[str, str]] = set()

    def _add(contact_type: str, value: str, label: str | None = None) -> None:
        cleaned = value.strip()
        if not cleaned:
            return
        key = (contact_type, cleaned.lower())
        if key not in seen:
            seen.add(key)
            cues.append(
                BusinessContactCue(
                    contact_type=contact_type,  # type: ignore[arg-type]
                    value=cleaned,
                    label=label,
                    source_url=page_url,
                )
            )

    # 1. Explicit mailto / tel / social links
    for anchor in soup.find_all("a", href=True):
        href = str(anchor["href"]).strip()
        lower = href.lower()
        if lower.startswith("mailto:"):
            addr = href[7:].split("?", 1)[0].strip().lower()
            if _is_valid_business_email(addr, domain):
                _add("email", addr, label="mailto")
        elif lower.startswith("tel:"):
            tel = href[4:].strip()
            if tel:
                _add("phone", tel, label="tel")
        elif "linkedin.com/company/" in lower:
            _add("social", href, label="linkedin_company")

    # 2. Corporate email patterns present in public page text
    for match in _EMAIL_RE.findall(visible_text):
        lower_email = match.lower()
        if _is_valid_business_email(lower_email, domain):
            _add("email", lower_email, label="public_page_text")

    # 3. Public business phone cues if none discovered from tel: links
    if not any(c.contact_type == "phone" for c in cues):
        for phone_match in _PHONE_RE.findall(visible_text)[:2]:
            _add("phone", phone_match.strip(), label="public_page_text")

    return cues[:15]


def _is_valid_business_email(email: str, company_domain: str) -> bool:
    if "@" not in email or email.endswith(_IGNORED_EMAIL_EXTS):
        return False
    local, dom = email.rsplit("@", 1)
    if not local or dom in _IGNORED_EMAIL_DOMAINS:
        return False
    if company_domain and dom == company_domain:
        return True
    role_prefixes = ("info", "sales", "contact", "contacto", "hello", "support", "ir", "press")
    return local in role_prefixes


def extract_leadership_cues_from_html(
    soup: BeautifulSoup,
    *,
    json_ld_blocks: list[dict[str, object]],
    page_url: str,
) -> list[LeadershipCue]:
    """Extract publicly disclosed executive roles from JSON-LD or team sections."""
    cues: list[LeadershipCue] = []
    seen: set[tuple[str, str]] = set()

    def _add(name: str, title: str, department: str | None = None) -> None:
        clean_name = " ".join(name.split()).strip()
        clean_title = " ".join(title.split()).strip()
        if not clean_name or not clean_title or len(clean_name) > 80:
            return
        key = (clean_name.lower(), clean_title.lower())
        if key not in seen:
            seen.add(key)
            cues.append(
                LeadershipCue(
                    name=clean_name,
                    role_title=clean_title,
                    department=department,
                    source_url=page_url,
                )
            )

    for block in json_ld_blocks:
        for role_key in ("founder", "founders", "employee", "member"):
            members = block.get(role_key)
            items = members if isinstance(members, list) else ([members] if members else [])
            for person in items:
                if isinstance(person, dict):
                    p_name = str(person.get("name") or "")
                    p_title = str(person.get("jobTitle") or ("Founder" if "founder" in role_key else ""))
                    _add(p_name, p_title)

    # Declarative structured leadership cards (`data-role="leadership"` or `.leadership-card` / `.team-member`)
    for card in soup.select("[data-role='leadership'], .leadership-card, .team-member"):
        name_el = card.find(["h2", "h3", "h4", "strong"])
        role_el = card.find(class_=re.compile(r"role|title|position", re.I)) or card.find("p")
        if name_el and role_el and name_el is not role_el:
            _add(name_el.get_text(" ", strip=True), role_el.get_text(" ", strip=True))

    return cues[:10]


_PRODUCT_HEADING_RE = re.compile(r"\b(products?|productos|solutions?|soluciones)\b", re.I)
_SERVICE_HEADING_RE = re.compile(r"\b(services?|servicios|capabilities|capacidades)\b", re.I)
_INLINE_PRODUCTS_RE = re.compile(r"(?:Products(?:\s+include)?|Productos)\s*:\s*([^.\n]{4,140})", re.I)
_INLINE_SERVICES_RE = re.compile(r"(?:Services(?:\s+include)?|Servicios)\s*:\s*([^.\n]{4,140})", re.I)


def extract_products_and_services_from_html(
    soup: BeautifulSoup,
    *,
    visible_text: str,
) -> tuple[list[str], list[str]]:
    """Deterministically extract products and services from headings/lists and labeled clauses."""
    products: list[str] = []
    services: list[str] = []
    seen_p: set[str] = set()
    seen_s: set[str] = set()

    def _add(target: list[str], seen: set[str], raw: str) -> None:
        cleaned = " ".join(raw.split()).strip(" .,-:;")
        if 2 <= len(cleaned) <= 80 and cleaned.lower() not in seen:
            seen.add(cleaned.lower())
            target.append(cleaned)

    for heading in soup.find_all(["h1", "h2", "h3", "h4", "strong"]):
        h_text = heading.get_text(" ", strip=True)
        if not h_text or len(h_text) > 60:
            continue
        is_prod = bool(_PRODUCT_HEADING_RE.search(h_text))
        is_serv = bool(_SERVICE_HEADING_RE.search(h_text))
        if not (is_prod or is_serv):
            continue
        next_list = heading.find_next(["ul", "ol"])
        if next_list is not None:
            for li in next_list.find_all("li")[:8]:
                val = li.get_text(" ", strip=True)
                if is_prod:
                    _add(products, seen_p, val)
                if is_serv:
                    _add(services, seen_s, val)

    for m in _INLINE_PRODUCTS_RE.findall(visible_text):
        for part in m.split(","):
            _add(products, seen_p, part)
    for m in _INLINE_SERVICES_RE.findall(visible_text):
        for part in m.split(","):
            _add(services, seen_s, part)

    return products[:10], services[:10]


def parse_html_artifact(
    *,
    url: str,
    final_url: str,
    http_status: int,
    content_type: str | None,
    html: str,
    headers: dict[str, str] | None = None,
    robots_allowed: bool = True,
) -> CrawledPageArtifact:
    """Parse crawled HTML into structured text, JSON-LD, links, and SHA-256 evidence."""
    soup = BeautifulSoup(html, "lxml")
    title = soup.title.get_text(" ", strip=True) if soup.title else None

    meta_desc: str | None = None
    desc_tag = soup.find("meta", attrs={"name": re.compile(r"^description$", re.I)})
    if desc_tag and desc_tag.get("content"):
        meta_desc = str(desc_tag["content"]).strip()

    json_ld_blocks: list[dict[str, object]] = []
    for ld_tag in soup.find_all("script", attrs={"type": "application/ld+json"}):
        raw_ld = ld_tag.get_text(strip=True)
        if not raw_ld:
            continue
        try:
            parsed_ld: Any = json.loads(raw_ld)
            if isinstance(parsed_ld, dict):
                json_ld_blocks.append(parsed_ld)
            elif isinstance(parsed_ld, list):
                json_ld_blocks.extend(item for item in parsed_ld if isinstance(item, dict))
        except json.JSONDecodeError:
            continue

    script_sources = [
        str(tag["src"]).strip()
        for tag in soup.find_all("script", src=True)
        if str(tag["src"]).strip()
    ]

    domain = extract_registered_domain(final_url)
    internal_links: list[str] = []
    seen_links: set[str] = set()
    for anchor in soup.find_all("a", href=True):
        href = str(anchor["href"]).strip()
        if not href or href.startswith(("#", "javascript:", "mailto:", "tel:")):
            continue
        abs_url = urljoin(final_url, href)
        parsed_abs = urlparse(abs_url)
        if parsed_abs.scheme not in ("http", "https"):
            continue
        if extract_registered_domain(abs_url) != domain:
            continue
        lower_path = parsed_abs.path.lower()
        if any(kw in lower_path for kw in _SUBPAGE_KEYWORDS):
            normalized_link = abs_url.split("#", 1)[0]
            if normalized_link not in seen_links and normalized_link != final_url:
                seen_links.add(normalized_link)
                internal_links.append(normalized_link)

    # Remove noise tags before extracting clean readable text
    text_soup = BeautifulSoup(html, "lxml")
    for noisy in text_soup(["script", "style", "noscript", "svg"]):
        noisy.decompose()
    raw_text = text_soup.get_text(" ", strip=True)
    clean_text = " ".join(raw_text.split())[:8000]
    content_sha = hashlib.sha256(html.encode("utf-8")).hexdigest()

    return CrawledPageArtifact(
        url=url,
        final_url=final_url,
        domain=domain,
        http_status=http_status,
        content_type=content_type,
        html=html,
        text_content=clean_text,
        title=title,
        meta_description=meta_desc,
        internal_links=internal_links[:10],
        script_sources=script_sources[:30],
        headers={k.lower(): v for k, v in (headers or {}).items()},
        raw_json_ld=json_ld_blocks,
        content_sha256=content_sha,
        robots_allowed=robots_allowed,
    )
