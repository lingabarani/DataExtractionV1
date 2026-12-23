"""Deterministic industry classification and NAICS-2022 taxonomy mapper for Stage 2."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass


@dataclass(frozen=True)
class NAICSRule:
    """Verified NAICS-2022 mapping rule for a specific business activity."""

    industry: str
    naics_code: str
    naics_description: str
    keywords: tuple[str, ...]


@dataclass(frozen=True)
class TaxonomyClassification:
    """Normalized industry taxonomy mapping with provenance, status, and conflict detection."""

    primary_industry: str | None
    taxonomy_code: str | None
    taxonomy_system: str | None
    sub_industries: tuple[str, ...]
    stage1_category: str | None = None
    naics_description: str | None = None
    classification_source: str = "unclassified"
    classification_confidence: float = 0.0
    classification_status: str = "unclassified"
    unmapped_reason: str | None = None
    industry_conflict: bool = False
    industry_conflict_reason: str | None = None


_TAXONOMY_RULES: tuple[NAICSRule, ...] = (
    NAICSRule(
        industry="Home Health Care Services",
        naics_code="621610",
        naics_description="Home Health Care Services",
        keywords=(
            "home health",
            "home nursing",
            "nursing",
            "enfermer",
            "cuidador",
            "a domicilio",
            "home care",
            "elder care",
            "hospice",
        ),
    ),
    NAICSRule(
        industry="Offices of Dentists",
        naics_code="621210",
        naics_description="Offices of Dentists",
        keywords=("dentist", "dental", "odontolog", "orthodont"),
    ),
    NAICSRule(
        industry="General Medical and Surgical Hospitals",
        naics_code="622110",
        naics_description="General Medical and Surgical Hospitals",
        keywords=("hospital",),
    ),
    NAICSRule(
        industry="Medical Laboratories",
        naics_code="621511",
        naics_description="Medical Laboratories",
        keywords=("medical lab", "diagnostic lab", "clinical laboratory", "laboratorio clinico"),
    ),
    NAICSRule(
        industry="Offices of Physicians & Clinics",
        naics_code="621111",
        naics_description="Offices of Physicians (except Mental Health Specialists)",
        keywords=(
            "physician",
            "doctor",
            "medico",
            "clinic",
            "clinica",
            "medical center",
            "outpatient",
            "urgent care",
            "pediatric",
            "cardiology",
            "dermatology",
        ),
    ),
    NAICSRule(
        industry="Software Publishers",
        naics_code="513210",
        naics_description="Software Publishers",
        keywords=("saas", "prepackaged software", "software publisher"),
    ),
    NAICSRule(
        industry="Enterprise Software & IT Services",
        naics_code="541511",
        naics_description="Custom Computer Programming Services",
        keywords=(
            "software",
            "it company",
            "information technology",
            "web development",
            "custom software",
            "developer",
            "sistemas",
            "app development",
        ),
    ),
    NAICSRule(
        industry="Machine Shops",
        naics_code="332710",
        naics_description="Machine Shops",
        keywords=(
            "machine shop",
            "machine shops",
            "cnc",
            "precision machining",
            "tool & die",
            "tool and die",
            "machining",
        ),
    ),
    NAICSRule(
        industry="Freight & Logistics",
        naics_code="484110",
        naics_description="General Freight Trucking, Local",
        keywords=(
            "logistics",
            "freight",
            "cargo",
            "trucking",
            "autotransporte",
            "logistica",
            "shipping",
        ),
    ),
    NAICSRule(
        industry="Warehousing & Storage",
        naics_code="493110",
        naics_description="General Warehousing and Storage",
        keywords=("warehouse", "warehousing", "almacen"),
    ),
    NAICSRule(
        industry="Biotechnology & Diagnostics",
        naics_code="541714",
        naics_description="Research and Development in Biotechnology (except Nanobiotechnology)",
        keywords=("biotech", "biotechnology", "biotecnolog", "life sciences", "pharma"),
    ),
    NAICSRule(
        industry="Management Consulting & Advisory",
        naics_code="541611",
        naics_description="Administrative Management and General Management Consulting Services",
        keywords=(
            "management consulting",
            "business consulting",
            "consultora de administrac",
            "consultoria",
            "advisory",
        ),
    ),
    NAICSRule(
        industry="Accounting & Auditing",
        naics_code="541211",
        naics_description="Offices of Certified Public Accountants",
        keywords=("accounting", "cpa", "auditing", "contabilidad"),
    ),
    NAICSRule(
        industry="Legal Services",
        naics_code="541110",
        naics_description="Offices of Lawyers",
        keywords=("law firm", "legal services", "attorney", "lawyer", "abogado"),
    ),
    NAICSRule(
        industry="Commercial Construction",
        naics_code="236220",
        naics_description="Commercial and Institutional Building Construction",
        keywords=("commercial construction", "building contractor", "constructora"),
    ),
    NAICSRule(
        industry="Restaurants & Food Services",
        naics_code="722511",
        naics_description="Full-Service Restaurants",
        keywords=("restaurant", "restaurante"),
    ),
    NAICSRule(
        industry="Hotels & Lodging",
        naics_code="721110",
        naics_description="Hotels (except Casino Hotels) and Motels",
        keywords=("hotel", "motel", "hospedaje"),
    ),
    NAICSRule(
        industry="Real Estate Brokerage",
        naics_code="531210",
        naics_description="Offices of Real Estate Agents and Brokers",
        keywords=("real estate", "realtor", "inmobiliaria"),
    ),
    NAICSRule(
        industry="Insurance Agencies & Brokerages",
        naics_code="524210",
        naics_description="Insurance Agencies and Brokerages",
        keywords=("insurance agency", "insurance broker", "seguros"),
    ),
    NAICSRule(
        industry="Advertising & Marketing",
        naics_code="541810",
        naics_description="Advertising Agencies",
        keywords=(
            "advertising agency",
            "advertising agencies",
            "marketing agency",
            "marketing agencies",
            "agencia de publicidad",
        ),
    ),
)

_SIC_PREFIX_MAP: dict[str, tuple[str, str, str]] = {
    "737": ("Enterprise Software & IT Services", "541511", "Custom Computer Programming Services"),
    "359": ("Industrial Manufacturing", "332710", "Machine Shops"),
    "441": ("Freight & Logistics", "484110", "General Freight Trucking, Local"),
    "283": (
        "Biotechnology & Diagnostics",
        "541714",
        "Research and Development in Biotechnology (except Nanobiotechnology)",
    ),
}


def _match_taxonomy_rule(text: str) -> tuple[NAICSRule | None, int]:
    lowered = text.lower()
    best_score = 0
    best_rule: NAICSRule | None = None
    for rule in _TAXONOMY_RULES:
        score = sum(1 for kw in rule.keywords if kw in lowered)
        if score > best_score:
            best_score = score
            best_rule = rule
    return best_rule, best_score


def classify_industry_taxonomy(
    *,
    llm_primary_industry: str | None = None,
    llm_sub_industries: list[str] | None = None,
    stage1_category: str | None = None,
    sic_code: str | None = None,
    text_evidence: str = "",
    primary_text_evidence: str = "",
    website_verified: bool = True,
) -> TaxonomyClassification:
    """Map Stage 1 + verified website evidence to NAICS-2022 without misleading fallbacks."""
    clean_s1 = stage1_category.strip() if stage1_category and stage1_category.strip() else None
    clean_llm = (
        llm_primary_industry.strip()
        if website_verified and llm_primary_industry and llm_primary_industry.strip()
        else None
    )

    if sic_code and len(sic_code.strip()) >= 3:
        prefix = sic_code.strip()[:3]
        if prefix in _SIC_PREFIX_MAP:
            label, code, desc = _SIC_PREFIX_MAP[prefix]
            subs = _dedupe_subs([clean_llm, clean_s1, *(llm_sub_industries or [])])
            return TaxonomyClassification(
                primary_industry=clean_llm or label,
                taxonomy_code=code,
                taxonomy_system="NAICS-2022",
                sub_industries=subs,
                stage1_category=clean_s1,
                naics_description=desc,
                classification_source="sic_code",
                classification_confidence=0.88,
                classification_status="verified",
            )

    s1_rule, _ = _match_taxonomy_rule(clean_s1) if clean_s1 else (None, 0)

    primary_ext_source = " ".join(
        part
        for part in (
            clean_llm or "",
            " ".join(llm_sub_industries or ()) if website_verified else "",
            primary_text_evidence[:800] if website_verified else "",
        )
        if part
    )
    primary_ext_rule, primary_ext_score = (
        _match_taxonomy_rule(primary_ext_source) if primary_ext_source else (None, 0)
    )
    body_ext_source = " ".join(
        part
        for part in (
            primary_ext_source,
            text_evidence[:2000] if website_verified else "",
        )
        if part
    )
    body_ext_rule, body_ext_score = (
        _match_taxonomy_rule(body_ext_source) if body_ext_source else (None, 0)
    )
    # Prefer primary identity evidence (title/headings/meta/LLM); require >=2 hits from body-only text
    if primary_ext_rule is not None and primary_ext_score > 0:
        ext_rule, ext_score = primary_ext_rule, primary_ext_score
    elif body_ext_rule is not None and body_ext_score >= 2:
        ext_rule, ext_score = body_ext_rule, body_ext_score
    else:
        ext_rule, ext_score = None, 0

    conflict = False
    conflict_reason: str | None = None
    # Normal hospitality co-occurrence: a hotel advertising an on-site restaurant is not a conflict
    is_hotel_restaurant_cooccurrence = (
        s1_rule is not None
        and ext_rule is not None
        and s1_rule.naics_code == "721110"
        and ext_rule.naics_code == "722511"
    )
    if (
        website_verified
        and s1_rule is not None
        and ext_rule is not None
        and s1_rule.naics_code != ext_rule.naics_code
        and ext_score > 0
        and not is_hotel_restaurant_cooccurrence
    ):
        conflict = True
        conflict_reason = (
            f"Verified website evidence ({ext_rule.industry} / {ext_rule.naics_code}) conflicts with "
            f"Stage 1 category ({clean_s1} -> {s1_rule.industry} / {s1_rule.naics_code})"
        )

    # 1. Stage 1 category matched a supported NAICS rule (primary evidence)
    if s1_rule is not None:
        subs = _dedupe_subs([clean_s1, *(llm_sub_industries or () if website_verified else ())])
        if conflict:
            return TaxonomyClassification(
                primary_industry=s1_rule.industry,
                taxonomy_code=s1_rule.naics_code,
                taxonomy_system="NAICS-2022",
                sub_industries=subs,
                stage1_category=clean_s1,
                naics_description=s1_rule.naics_description,
                classification_source="stage1_category",
                classification_confidence=0.55,
                classification_status="conflict",
                industry_conflict=True,
                industry_conflict_reason=conflict_reason,
            )

        if website_verified and ext_rule is not None and ext_rule.naics_code == s1_rule.naics_code:
            return TaxonomyClassification(
                primary_industry=clean_llm or s1_rule.industry,
                taxonomy_code=s1_rule.naics_code,
                taxonomy_system="NAICS-2022",
                sub_industries=subs,
                stage1_category=clean_s1,
                naics_description=s1_rule.naics_description,
                classification_source="stage1_and_verified_website",
                classification_confidence=0.92,
                classification_status="verified",
            )

        return TaxonomyClassification(
            primary_industry=s1_rule.industry,
            taxonomy_code=s1_rule.naics_code,
            taxonomy_system="NAICS-2022",
            sub_industries=subs,
            stage1_category=clean_s1,
            naics_description=s1_rule.naics_description,
            classification_source="stage1_category",
            classification_confidence=0.82 if website_verified else 0.78,
            classification_status="verified" if website_verified else "provisional",
        )

    # 2. Stage 1 category unmapped/absent, but verified official website provides supported NAICS
    if website_verified and ext_rule is not None:
        subs = _dedupe_subs([clean_s1, *(llm_sub_industries or [])])
        return TaxonomyClassification(
            primary_industry=clean_llm or ext_rule.industry,
            taxonomy_code=ext_rule.naics_code,
            taxonomy_system="NAICS-2022",
            sub_industries=subs,
            stage1_category=clean_s1,
            naics_description=ext_rule.naics_description,
            classification_source="verified_website",
            classification_confidence=0.85,
            classification_status="verified",
        )

    # 3. Unsupported, ambiguous, or missing category -> DO NOT assign generic 541990
    subs = _dedupe_subs([clean_s1, *(llm_sub_industries or () if website_verified else ())])
    if clean_s1 or clean_llm:
        return TaxonomyClassification(
            primary_industry=clean_llm or clean_s1,
            taxonomy_code=None,
            taxonomy_system=None,
            sub_industries=subs,
            stage1_category=clean_s1,
            naics_description=None,
            classification_source="verified_website" if clean_llm else "stage1_category",
            classification_confidence=0.45 if clean_llm else 0.35,
            classification_status="provisional",
            unmapped_reason="unsupported_or_ambiguous_category",
        )

    return TaxonomyClassification(
        primary_industry=None,
        taxonomy_code=None,
        taxonomy_system=None,
        sub_industries=(),
        stage1_category=None,
        naics_description=None,
        classification_source="unclassified",
        classification_confidence=0.0,
        classification_status="unclassified",
        unmapped_reason="missing_category_and_evidence",
    )


def summarize_naics_coverage(categories: Sequence[str]) -> dict[str, object]:
    """Compute deterministic NAICS mapping coverage across a sequence of Stage 1 category strings."""
    total = len(categories)
    unique_labels = len({cat.strip() for cat in categories if cat and cat.strip()})
    mapped = 0
    unmapped = 0
    mapped_codes: dict[str, int] = {}
    for cat in categories:
        res = classify_industry_taxonomy(stage1_category=cat, website_verified=False)
        if res.taxonomy_code:
            mapped += 1
            mapped_codes[res.taxonomy_code] = mapped_codes.get(res.taxonomy_code, 0) + 1
        else:
            unmapped += 1
    return {
        "total_reviewed": total,
        "unique_category_labels": unique_labels,
        "mapped_count": mapped,
        "unmapped_count": unmapped,
        "distinct_naics_codes": len(mapped_codes),
        "naics_distribution": mapped_codes,
    }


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
