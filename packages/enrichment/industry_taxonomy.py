"""
Deterministic NAICS-2022 company-industry taxonomy mapper for Stage 2.
Selectively adapted from dev/roshan `stage_2_enrichment/taxonomy.py`,
with the silent `"541990" / "Business Services"` fallback removed so
unmatched companies are honestly reported as unclassified (`None`).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import List, Optional, Tuple


@dataclass(frozen=True)
class IndustryTaxonomyClassification:
    """Normalized NAICS-2022 industry classification (nullable when uncertain)."""

    primary_industry: Optional[str]
    taxonomy_code: Optional[str]
    taxonomy_system: str
    sub_industries: Tuple[str, ...]
    matched: bool


_TAXONOMY_RULES: Tuple[Tuple[str, str, Tuple[str, ...]], ...] = (
    (
        "Enterprise Software & SaaS",
        "541511",
        (
            "software", "saas", "cloud", "platform", "prepackaged software",
            "developer tools", "ai ", "machine learning", "analytics",
        ),
    ),
    (
        "Industrial Manufacturing",
        "332710",
        (
            "manufacturing", "machinery", "fabricacion", "maquinaria",
            "cnc", "precision", "automation", "robotics", "industrial",
        ),
    ),
    (
        "Freight & Logistics",
        "484110",
        (
            "logistics", "freight", "cargo", "transportation", "autotransporte",
            "logistica", "shipping", "supply chain", "warehouse",
        ),
    ),
    (
        "Biotechnology & Diagnostics",
        "541714",
        ("biotech", "diagnostic", "pharma", "clinical", "laboratory", "life sciences"),
    ),
    (
        "Financial Technology & Advisory",
        "541611",
        ("fintech", "consulting", "advisory", "financial", "payments", "accounting"),
    ),
)

_SIC_PREFIX_MAP = {
    "737": ("Enterprise Software & SaaS", "541511"),
    "359": ("Industrial Manufacturing", "332710"),
    "441": ("Freight & Logistics", "484110"),
    "283": ("Biotechnology & Diagnostics", "541714"),
}


def _dedupe_subs(raw: List[Optional[str]]) -> Tuple[str, ...]:
    out: List[str] = []
    seen = set()
    for item in raw:
        if not item:
            continue
        cleaned = str(item).strip()
        key = cleaned.lower()
        if cleaned and key not in seen:
            seen.add(key)
            out.append(cleaned)
    return tuple(out)


def classify_industry_taxonomy(
    *,
    llm_primary_industry: Optional[str] = None,
    llm_sub_industries: Optional[List[str]] = None,
    stage1_category: Optional[str] = None,
    sic_code: Optional[str] = None,
    text_evidence: str = "",
) -> IndustryTaxonomyClassification:
    """Map industry cues and optional SIC codes deterministically to NAICS-2022."""
    combined = " ".join(
        part
        for part in (
            llm_primary_industry or "",
            " ".join(llm_sub_industries or ()),
            stage1_category or "",
            text_evidence[:2000],
        )
        if part
    ).lower()

    if sic_code and len(sic_code.strip()) >= 3:
        prefix = sic_code.strip()[:3]
        if prefix in _SIC_PREFIX_MAP:
            label, code = _SIC_PREFIX_MAP[prefix]
            subs = _dedupe_subs([llm_primary_industry, stage1_category, *(llm_sub_industries or [])])
            return IndustryTaxonomyClassification(
                primary_industry=llm_primary_industry or label,
                taxonomy_code=code,
                taxonomy_system="NAICS-2022",
                sub_industries=subs,
                matched=True,
            )

    best_score = 0
    best_label: Optional[str] = None
    best_code: Optional[str] = None
    for label, code, keywords in _TAXONOMY_RULES:
        score = sum(1 for kw in keywords if kw in combined)
        if score > best_score:
            best_score = score
            best_label = label
            best_code = code

    subs = _dedupe_subs([stage1_category, *(llm_sub_industries or [])])
    if best_score == 0:
        return IndustryTaxonomyClassification(
            primary_industry=llm_primary_industry or None,
            taxonomy_code=None,
            taxonomy_system="NAICS-2022",
            sub_industries=subs,
            matched=False,
        )

    return IndustryTaxonomyClassification(
        primary_industry=llm_primary_industry or best_label,
        taxonomy_code=best_code,
        taxonomy_system="NAICS-2022",
        sub_industries=subs,
        matched=True,
    )


__all__ = ["IndustryTaxonomyClassification", "classify_industry_taxonomy"]
