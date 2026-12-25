"""Canonical Google Maps domain, country and completeness mapping."""
from typing import Any, Dict, Optional
from urllib.parse import urlparse

CANONICAL_GMAPS_SOURCE = "GOOGLE_MAPS"


def extract_domain_from_url(url: Optional[str]) -> Optional[str]:
    """Extracts clean registered domain from a website URL."""
    if not url:
        return None
    url = url.strip()
    if not url or url.lower() in ("null", "none", "n/a"):
        return None
    if not url.startswith(("http://", "https://")):
        url = "https://" + url
    try:
        parsed = urlparse(url)
        netloc = parsed.netloc.lower()
        if netloc.startswith("www."):
            netloc = netloc[4:]
        return netloc.split(":")[0] if netloc else None
    except Exception:
        return None


def calculate_gmaps_quality_score(place: Dict[str, Any]) -> int:
    """Calculates data completeness score (0-100) for a scraped place."""
    score = 0
    if place.get("name"):
        score += 20
    if place.get("latitude") and place.get("longitude"):
        score += 20
    if place.get("phone") or place.get("phone_e164"):
        score += 15
    if place.get("website"):
        score += 15
    if place.get("address") or place.get("street_address"):
        score += 10
    if place.get("city") and (place.get("region") or place.get("state_code")):
        score += 10
    if place.get("category"):
        score += 10
    return min(100, score)


def _normalize_country(country_code: Optional[str], country: Optional[str]) -> tuple[str, str]:
    """Returns canonical (country_code_2, country_name) pair."""
    cc = (country_code or "").strip().upper()
    c_name = (country or "").strip()
    if cc == "MX" or "mexico" in c_name.lower() or "méxico" in c_name.lower():
        return "MX", "Mexico"
    if cc == "CA" and "canada" in c_name.lower():
        return "CA", "Canada"
    if cc == "US" or not cc or "united states" in c_name.lower():
        return "US", c_name or "United States"
    return cc[:2], c_name or cc
