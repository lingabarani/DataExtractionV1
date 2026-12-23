"""Stage 2 Phase 1 dynamic SearXNG query generator."""

from __future__ import annotations

import hashlib
from collections.abc import Sequence

from packages.agents.stage_2_enrichment.query_prioritizer import QueryPrioritizationService
from packages.agents.stage_2_enrichment.query_templates import (
    QUERY_TEMPLATE_REGISTRY,
    QueryTemplate,
)
from packages.agents.stage_2_enrichment.schemas import (
    GeneratedSearXNGQuery,
    Stage2OrganizationInput,
)

_HEALTHCARE_KEYWORDS = (
    "hospital",
    "clinic",
    "medical",
    "health",
    "dental",
    "pharma",
    "diagnostic",
    "salud",
    "clinica",
    "medico",
)
_MANUFACTURING_KEYWORDS = (
    "manufactur",
    "factory",
    "industrial",
    "machining",
    "fabrication",
    "foundry",
    "automotive",
    "aerospace",
    "manufactura",
    "fabrica",
)
_IT_KEYWORDS = (
    "software",
    "technology",
    "saas",
    "cloud",
    "cyber",
    "data",
    "it service",
    "consulting",
    "developer",
    "tecnologia",
    "sistemas",
)


def detect_industry_segment(business_category: str | None) -> str:
    """Classify business category into a coarse query-tailoring segment."""
    if not business_category:
        return "general"
    low = business_category.lower()
    if any(kw in low for kw in _HEALTHCARE_KEYWORDS):
        return "healthcare"
    if any(kw in low for kw in _MANUFACTURING_KEYWORDS):
        return "manufacturing"
    if any(kw in low for kw in _IT_KEYWORDS):
        return "it"
    return "general"


def _deterministic_query_id(
    organization_id: str,
    category: str,
    language: str,
    query_text: str,
) -> str:
    digest = hashlib.sha256(
        f"{organization_id}|{category}|{language}|{query_text}".encode("utf-8")
    ).hexdigest()
    return f"sq_{digest[:16]}"


def _format_location(org: Stage2OrganizationInput, *, country_label: str) -> str:
    parts = [p for p in (org.city, org.state_name or org.state, country_label) if p]
    return " ".join(parts)


class DynamicSearXNGQueryGenerator:
    """Generates prioritized, country- and industry-aware SearXNG queries for Stage 2."""

    def __init__(
        self,
        *,
        templates: Sequence[QueryTemplate] = QUERY_TEMPLATE_REGISTRY,
        prioritizer: QueryPrioritizationService | None = None,
        max_queries_per_org: int = 20,
    ) -> None:
        self._templates = tuple(templates)
        self._prioritizer = prioritizer or QueryPrioritizationService(
            max_queries_per_org=max_queries_per_org
        )

    def generate_for_organization(
        self,
        org: Stage2OrganizationInput,
        *,
        max_queries: int | None = None,
        languages: Sequence[str] | None = None,
    ) -> list[GeneratedSearXNGQuery]:
        """Generate and optimize SearXNG queries for a single organization."""
        cc = org.country.strip().upper() or "US"
        industry = detect_industry_segment(org.business_category)
        allowed_langs = (
            {lang.strip().lower() for lang in languages if lang.strip()}
            if languages
            else ({"es", "en"} if cc == "MX" else {"en"})
        )

        location_en = _format_location(
            org, country_label="Mexico" if cc == "MX" else "USA"
        )
        location_es = _format_location(
            org, country_label="México" if cc == "MX" else "EE.UU."
        )
        state_name_or_code = org.state_name or org.state or ""
        category_term = (org.business_category or "").strip()

        raw_queries: list[GeneratedSearXNGQuery] = []
        for tpl in self._templates:
            if tpl.country_scope != "ALL" and tpl.country_scope != cc:
                continue
            if tpl.language not in allowed_langs:
                continue
            if tpl.requires_domain and not org.verified_domain:
                continue
            if tpl.industry_tags and industry not in tpl.industry_tags:
                continue
            if "{category_term}" in tpl.pattern and not category_term:
                continue

            rendered = tpl.pattern.format(
                company_name=org.company_name.replace('"', "").strip(),
                domain=org.verified_domain or "",
                location_en=location_en,
                location_es=location_es,
                state_name_or_code=state_name_or_code,
                category_term=category_term,
            )
            cleaned_text = " ".join(rendered.split())
            if not cleaned_text:
                continue

            # Boost domain-targeted queries slightly when verified_domain is present
            priority = tpl.base_priority
            if tpl.requires_domain and org.verified_domain:
                priority = max(1, priority)
            elif tpl.language == "es" and cc == "MX":
                priority = max(1, priority)

            raw_queries.append(
                GeneratedSearXNGQuery(
                    organization_id=org.organization_id,
                    query_id=_deterministic_query_id(
                        str(org.organization_id),
                        tpl.category,
                        tpl.language,
                        cleaned_text,
                    ),
                    query_category=tpl.category,
                    query_text=cleaned_text,
                    priority=priority,
                    country=cc,
                    language=tpl.language,
                    execution_status="pending",
                )
            )

        return self._prioritizer.optimize(raw_queries, max_queries=max_queries)

    def generate_for_batch(
        self,
        organizations: Sequence[Stage2OrganizationInput],
        *,
        max_queries_per_org: int | None = None,
        languages: Sequence[str] | None = None,
    ) -> dict[str, list[GeneratedSearXNGQuery]]:
        """Generate optimized queries keyed by str(organization_id) for a batch."""
        return {
            str(org.organization_id): self.generate_for_organization(
                org,
                max_queries=max_queries_per_org,
                languages=languages,
            )
            for org in organizations
        }
