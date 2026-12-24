"""
Calibrated per-field and aggregate confidence scoring for Stage 2 enrichments.
Adapted from dev/roshan `stage_2_enrichment/confidence.py` to treat
unclassified (`taxonomy_code=None`) honestly with no synthetic NAICS boost.
"""

from __future__ import annotations

from typing import Any, Dict, Tuple


def score_enriched_profile(
    profile: Dict[str, Any],
    *,
    website_verified: bool,
    llm_used: bool,
    crawled_pages_count: int,
) -> Tuple[Dict[str, float], float]:
    """Compute per-field confidence breakdown and weighted overall confidence [0..1]."""
    ai_boost = 0.08 if llm_used else 0.0
    crawl_boost = min(0.15, 0.08 * max(0, crawled_pages_count))

    company_name = profile.get("company_name")
    taxonomy_code = profile.get("taxonomy_code")
    primary_industry = profile.get("primary_industry")
    classification_confidence = float(profile.get("classification_confidence") or 0.0)
    summary = profile.get("summary") or ""
    tech_stack = profile.get("tech_stack") or []
    business_contacts = profile.get("business_contacts") or []
    leadership_cues = profile.get("leadership_cues") or []

    scores: Dict[str, float] = {
        "website": 0.95 if website_verified else (0.55 if crawled_pages_count > 0 else 0.2),
        "company_name": 0.92 if company_name else 0.0,
        "industry_taxonomy": (
            round(classification_confidence, 3)
            if classification_confidence > 0
            else (
                min(0.95, 0.72 + ai_boost + crawl_boost)
                if taxonomy_code
                else (0.45 if primary_industry else 0.0)
            )
        ),
        "summary": (
            min(0.92, 0.65 + ai_boost + crawl_boost)
            if len(summary) >= 25
            else 0.25
        ),
        "tech_stack": min(0.9, 0.55 + 0.08 * len(tech_stack)) if tech_stack else 0.2,
        "business_contacts": min(0.92, 0.6 + 0.1 * len(business_contacts)) if business_contacts else 0.2,
        "leadership_cues": min(0.88, 0.65 + 0.08 * len(leadership_cues)) if leadership_cues else 0.15,
    }

    weighted = (
        0.24 * scores["website"]
        + 0.22 * scores["company_name"]
        + 0.22 * scores["industry_taxonomy"]
        + 0.14 * scores["summary"]
        + 0.08 * scores["tech_stack"]
        + 0.10 * scores["business_contacts"]
    )
    rounded = {k: round(v, 3) for k, v in scores.items()}
    return rounded, round(min(1.0, max(0.0, weighted)), 3)


__all__ = ["score_enriched_profile"]
