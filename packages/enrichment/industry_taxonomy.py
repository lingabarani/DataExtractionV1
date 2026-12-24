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
        "Home Health Care Services",
        "621610",
        (
            "home health", "home nursing", "nursing", "enfermer", "cuidador",
            "a domicilio", "home care", "elder care", "hospice",
        ),
    ),
    (
        "Offices of Dentists",
        "621210",
        ("dentist", "dental", "odontolog", "orthodont"),
    ),
    (
        "General Medical and Surgical Hospitals",
        "622110",
        ("hospital",),
    ),
    (
        "Medical Laboratories",
        "621511",
        ("medical lab", "diagnostic lab", "clinical laboratory", "laboratorio clinico"),
    ),
    (
        "Offices of Physicians & Clinics",
        "621111",
        (
            "physician", "doctor", "medico", "clinic", "clinica",
            "medical center", "outpatient", "urgent care", "pediatric",
        ),
    ),
    (
        "Software Publishers",
        "513210",
        ("saas", "prepackaged software", "software publisher"),
    ),
    (
        "Enterprise Software & SaaS",
        "541511",
        (
            "software", "saas", "cloud", "platform", "prepackaged software",
            "developer tools", "ai ", "machine learning", "analytics",
            "web development", "custom software", "sistemas",
        ),
    ),
    (
        "Industrial Manufacturing",
        "332710",
        (
            "manufacturing", "machinery", "fabricacion", "maquinaria",
            "cnc", "precision", "automation", "robotics", "industrial",
            "machine shop", "tool & die",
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


@dataclass(frozen=True)
class GlobalTaxonomyRule:
    """Country-independent hierarchical category with aliases and optional NAICS mapping."""

    canonical_category: str
    category_path: Tuple[str, ...]
    aliases: Tuple[str, ...]
    optional_naics_code: Optional[str] = None


_GLOBAL_TAXONOMY_RULES: Tuple[GlobalTaxonomyRule, ...] = (
    GlobalTaxonomyRule(
        canonical_category="Healthcare & Clinical Services",
        category_path=("Healthcare", "Clinical & Medical Services"),
        aliases=(
            "hospital", "clinic", "clinica", "medical", "medico", "dentist",
            "dental", "odontolog", "home health", "nursing", "enfermer",
            "diagnostic", "laboratory", "laboratorio", "pharma", "biotech",
        ),
        optional_naics_code="621111",
    ),
    GlobalTaxonomyRule(
        canonical_category="Software & Information Technology",
        category_path=("Technology", "Software & IT Services"),
        aliases=(
            "software", "saas", "cloud", "platform", "developer", "ai ",
            "machine learning", "analytics", "sistemas", "tecnologia",
            "information technology", "cyber",
        ),
        optional_naics_code="541511",
    ),
    GlobalTaxonomyRule(
        canonical_category="Industrial Manufacturing & Precision Engineering",
        category_path=("Manufacturing", "Industrial & Precision Engineering"),
        aliases=(
            "manufacturing", "manufactura", "machinery", "maquinaria",
            "fabricacion", "fabrica", "cnc", "precision", "automation",
            "robotics", "industrial", "machine shop", "tool & die",
        ),
        optional_naics_code="332710",
    ),
    GlobalTaxonomyRule(
        canonical_category="Logistics, Freight & Supply Chain",
        category_path=("Transportation & Logistics", "Freight & Supply Chain"),
        aliases=(
            "logistics", "logistica", "freight", "cargo", "transportation",
            "autotransporte", "shipping", "supply chain", "warehouse",
        ),
        optional_naics_code="484110",
    ),
    GlobalTaxonomyRule(
        canonical_category="Financial, Banking & Professional Advisory",
        category_path=("Financial & Professional Services", "Banking & Advisory"),
        aliases=(
            "fintech", "consulting", "advisory", "financial", "payments",
            "accounting", "bank", "credit union", "banca", "finanzas",
        ),
        optional_naics_code="541611",
    ),
)


@dataclass(frozen=True)
class GlobalTaxonomyClassification:
    """Country-independent global taxonomy outcome preserving source-native metadata."""

    primary_category: Optional[str]
    category_path: Tuple[str, ...]
    secondary_categories: Tuple[str, ...]
    matched_aliases: Tuple[str, ...]
    source_native_category: Optional[str]
    source_native_code: Optional[str]
    optional_naics_code: Optional[str]
    classification_status: str  # deterministic | unknown
    llm_required: bool


def classify_global_taxonomy(
    *,
    source_native_category: Optional[str] = None,
    source_native_code: Optional[str] = None,
    text_evidence: str = "",
    llm_primary_industry: Optional[str] = None,
    allow_optional_naics: bool = True,
) -> GlobalTaxonomyClassification:
    """
    Classify a business into DataExtraction's country-independent global taxonomy.
    Preserves source-native category/code, supports multi-category assignment,
    does not force NAICS globally, and avoids mandatory LLM inference when
    deterministic rules match.
    """
    combined = " ".join(
        part for part in (source_native_category or "", llm_primary_industry or "", text_evidence[:2000]) if part
    ).lower()

    scored: List[Tuple[int, GlobalTaxonomyRule, List[str]]] = []
    for rule in _GLOBAL_TAXONOMY_RULES:
        hits = [alias for alias in rule.aliases if alias in combined]
        if hits:
            scored.append((len(hits), rule, hits))

    scored.sort(key=lambda item: item[0], reverse=True)

    optional_naics: Optional[str] = None
    if allow_optional_naics:
        naics_res = classify_industry_taxonomy(
            llm_primary_industry=llm_primary_industry,
            stage1_category=source_native_category,
            text_evidence=text_evidence,
        )
        optional_naics = naics_res.taxonomy_code

    if not scored:
        return GlobalTaxonomyClassification(
            primary_category=None,
            category_path=(),
            secondary_categories=(),
            matched_aliases=(),
            source_native_category=source_native_category,
            source_native_code=source_native_code,
            optional_naics_code=optional_naics,
            classification_status="unknown",
            llm_required=True,
        )

    best_rule = scored[0][1]
    secondaries = tuple(item[1].canonical_category for item in scored[1:])
    matched_aliases = tuple(dict.fromkeys(alias for _, _, hits in scored for alias in hits))
    return GlobalTaxonomyClassification(
        primary_category=best_rule.canonical_category,
        category_path=best_rule.category_path,
        secondary_categories=secondaries,
        matched_aliases=matched_aliases,
        source_native_category=source_native_category,
        source_native_code=source_native_code,
        optional_naics_code=optional_naics or (best_rule.optional_naics_code if allow_optional_naics else None),
        classification_status="deterministic",
        llm_required=False,
    )


__all__ = [
    "IndustryTaxonomyClassification",
    "classify_industry_taxonomy",
    "GlobalTaxonomyRule",
    "GlobalTaxonomyClassification",
    "classify_global_taxonomy",
]
