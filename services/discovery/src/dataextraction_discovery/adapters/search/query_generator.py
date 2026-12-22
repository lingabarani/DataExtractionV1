"""
Dynamic Stage 2 search query generator from Stage 1 business observations.
Replaces the former 1-line scaffold in `services/discovery/`.
"""

from __future__ import annotations

from typing import Any, Dict, List


def generate_discovery_queries(business: Dict[str, Any], *, max_queries: int = 3) -> List[str]:
    """
    Generates ranked, deduplicated web-discovery queries from a Stage 1
    business observation dictionary (name, legal_name, city, state/region,
    category, phone, country).
    """
    name = str(
        business.get("name")
        or business.get("business_name")
        or business.get("company_name")
        or business.get("legal_name")
        or ""
    ).strip()
    if not name:
        return []

    city = str(business.get("city") or "").strip()
    state = str(business.get("state_code") or business.get("state") or business.get("region") or "").strip()
    category = str(business.get("category") or business.get("primary_category") or "").strip()
    country = str(business.get("country_code") or business.get("country") or "").strip()

    location = " ".join(part for part in (city, state) if part).strip()
    candidates = [
        " ".join(part for part in (f'"{name}"', location, "official website") if part).strip(),
        " ".join(part for part in (name, location, category) if part).strip(),
        " ".join(part for part in (f'"{name}"', country, "site:linkedin.com/company") if part).strip(),
    ]

    queries: List[str] = []
    seen = set()
    for q in candidates:
        norm = q.lower()
        if q and norm not in seen:
            seen.add(norm)
            queries.append(q)
        if len(queries) >= max_queries:
            break
    return queries


__all__ = ["generate_discovery_queries"]
