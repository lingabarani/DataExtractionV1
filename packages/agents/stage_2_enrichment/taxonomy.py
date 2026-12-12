"""Deterministic industry classification and NAICS-2022 taxonomy mapper for Stage 2."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class TaxonomyClassification:
    """Normalized industry taxonomy mapping."""

    primary_industry: str
    taxonomy_code: str
    taxonomy_system: str
    sub_industries: tuple[str, ...]


_TAXONOMY_RULES: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    (
        "Enterprise Software & SaaS",
        "541511",
        (
            "software",
            "saas",
            "cloud",
            "platform",
            "prepackaged software",
            "developer tools",
            "ai ",
            "machine learning",
            "analytics",
        ),
    ),
    (
        "Industrial Manufacturing",
        "332710",
        (
            "manufacturing",
            "machinery",
            "fabricacion",
            "maquinaria",
            "cnc",
            "precision",
            "automation",
            "robotics",
            "industrial",
        ),
    ),
    (
        "Freight & Logistics",
        "484110",
        (
            "logistics",
            "freight",
            "cargo",
            "transportation",
            "autotransporte",
            "logistica",
            "shipping",
            "supply chain",
            "warehouse",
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

_SIC_PREFIX_MAP: dict[str, tuple[str, str]] = {
    "737": ("Enterprise Software & SaaS", "541511"),
    "359": ("Industrial Manufacturing", "332710"),
    "441": ("Freight & Logistics", "484110"),
    "283": ("Biotechnology & Diagnostics", "541714"),
}


def classify_industry_taxonomy(
    *,
    llm_primary_industry: str | None = None,
    llm_sub_industries: list[str] | None = None,
    stage1_category: str | None = None,
    sic_code: str | None = None,
    text_evidence: str = "",
) -> TaxonomyClassification:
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
            return TaxonomyClassification(
                primary_industry=llm_primary_industry or label,
                taxonomy_code=code,
                taxonomy_system="NAICS-2022",
                sub_industries=subs,
            )

    best_score = 0
    best_label = llm_primary_industry or stage1_category or "Business Services"
    best_code = "541990"
    for label, code, keywords in _TAXONOMY_RULES:
        score = sum(1 for kw in keywords if kw in combined)
        if score > best_score:
            best_score = score
            best_label = label
            best_code = code

    subs = _dedupe_subs([stage1_category, *(llm_sub_industries or [])])
    return TaxonomyClassification(
        primary_industry=llm_primary_industry or best_label,
        taxonomy_code=best_code,
        taxonomy_system="NAICS-2022",
        sub_industries=subs,
    )


def _dedupe_subs(raw: list[str | None]) -> tuple[str, ...]:
    out: list[str] = []
    seen: set[str] = set()
    for item in raw:
        if not item:
            continue
        cleaned = item.strip()
        if cleaned and cleaned.lower() not in seen:
            seen.add(cleaned.lower())
            out.append(cleaned)
    return tuple(out[:8])
