"""Calibrated per-field and aggregate confidence scoring for Stage 2 enrichments."""

from __future__ import annotations

from packages.agents.stage_2_enrichment.schemas import ExtractedCompanyProfile


def score_enriched_profile(
    profile: ExtractedCompanyProfile,
    *,
    website_verified: bool,
    llm_used: bool,
    crawled_pages_count: int,
) -> tuple[dict[str, float], float]:
    """Compute per-field confidence breakdown and weighted overall confidence."""
    ai_boost = 0.08 if llm_used else 0.0
    crawl_boost = min(0.15, 0.08 * crawled_pages_count)

    scores: dict[str, float] = {
        "website": 0.95 if website_verified else (0.55 if crawled_pages_count > 0 else 0.2),
        "company_name": 0.92 if profile.company_name else 0.0,
        "industry_taxonomy": (
            round(profile.classification_confidence, 3)
            if profile.classification_confidence > 0
            else (
                min(0.95, 0.72 + ai_boost + crawl_boost)
                if profile.taxonomy_code
                else (0.45 if profile.primary_industry else 0.15)
            )
        ),
        "summary": (
            min(0.92, 0.65 + ai_boost + crawl_boost)
            if profile.summary and len(profile.summary) >= 25
            else 0.25
        ),
        "tech_stack": min(0.9, 0.55 + 0.08 * len(profile.tech_stack)) if profile.tech_stack else 0.2,
        "business_contacts": (
            min(0.92, 0.6 + 0.1 * len(profile.business_contacts))
            if profile.business_contacts
            else 0.2
        ),
        "leadership_cues": (
            min(0.88, 0.65 + 0.08 * len(profile.leadership_cues))
            if profile.leadership_cues
            else 0.15
        ),
    }

    weighted = (
        0.24 * scores["website"]
        + 0.22 * scores["company_name"]
        + 0.22 * scores["industry_taxonomy"]
        + 0.14 * scores["summary"]
        + 0.08 * scores["tech_stack"]
        + 0.10 * scores["business_contacts"]
    )
    rounded_scores = {k: round(v, 3) for k, v in scores.items()}
    return rounded_scores, round(min(1.0, max(0.0, weighted)), 3)
