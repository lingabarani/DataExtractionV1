"""RapidFuzz multi-signal fuzzy matcher with strict negative conflict guards."""

from __future__ import annotations

from dataclasses import dataclass

from rapidfuzz import fuzz

from packages.agents.stage_3_identity.blocking import NormalizedEntityCandidate


@dataclass(frozen=True)
class FuzzyMatchBreakdown:
    """Explainable pairwise similarity signals computed via RapidFuzz."""

    name_similarity: float
    address_similarity: float
    domain_match: bool
    phone_match: bool
    state_match: bool
    postal_match: bool
    conflicting_domain: bool
    conflicting_country: bool
    combined_score: float


def compute_pairwise_similarity(
    left: NormalizedEntityCandidate,
    right: NormalizedEntityCandidate,
) -> FuzzyMatchBreakdown:
    """Compute weighted RapidFuzz similarity while guarding against domain/country conflicts."""
    if (
        left.country_code
        and right.country_code
        and left.country_code != right.country_code
    ):
        return FuzzyMatchBreakdown(
            name_similarity=0.0,
            address_similarity=0.0,
            domain_match=False,
            phone_match=False,
            state_match=False,
            postal_match=False,
            conflicting_domain=False,
            conflicting_country=True,
            combined_score=0.0,
        )

    conflicting_domain = bool(
        left.normalized_domain
        and right.normalized_domain
        and left.normalized_domain != right.normalized_domain
    )
    if conflicting_domain:
        return FuzzyMatchBreakdown(
            name_similarity=0.0,
            address_similarity=0.0,
            domain_match=False,
            phone_match=False,
            state_match=False,
            postal_match=False,
            conflicting_domain=True,
            conflicting_country=False,
            combined_score=0.0,
        )

    l_name = left.normalized_name
    r_name = right.normalized_name
    if l_name and r_name:
        token_sort = fuzz.token_sort_ratio(l_name, r_name) / 100.0
        wratio = fuzz.WRatio(l_name, r_name) / 100.0
        name_sim = round(0.65 * token_sort + 0.35 * wratio, 4)
    else:
        name_sim = 0.0

    domain_match = bool(
        left.normalized_domain
        and right.normalized_domain
        and left.normalized_domain == right.normalized_domain
    )
    phone_match = bool(
        left.normalized_phone
        and right.normalized_phone
        and left.normalized_phone == right.normalized_phone
    )
    state_match = bool(
        left.state_code and right.state_code and left.state_code == right.state_code
    )
    postal_match = bool(
        left.postal_code
        and right.postal_code
        and left.postal_code[:5] == right.postal_code[:5]
    )

    if left.normalized_address and right.normalized_address:
        addr_sim = round(
            fuzz.token_sort_ratio(left.normalized_address, right.normalized_address) / 100.0,
            4,
        )
    else:
        addr_sim = 0.0

    # Adaptive combination preserving precision whether websites/phones are present or missing
    score = 0.55 * name_sim
    total_weight = 0.55

    if left.normalized_domain and right.normalized_domain:
        score += 0.25 * (1.0 if domain_match else 0.0)
        total_weight += 0.25
    if left.normalized_phone and right.normalized_phone:
        score += 0.15 * (1.0 if phone_match else 0.0)
        total_weight += 0.15
    if left.normalized_address and right.normalized_address:
        score += 0.12 * addr_sim
        total_weight += 0.12
    if left.state_code and right.state_code:
        score += 0.08 * (1.0 if state_match else 0.0)
        total_weight += 0.08
    if left.postal_code and right.postal_code:
        score += 0.08 * (1.0 if postal_match else 0.0)
        total_weight += 0.08

    normalized_score = score / total_weight if total_weight > 0 else 0.0
    if (domain_match or phone_match) and name_sim >= 0.72:
        normalized_score = max(normalized_score, 0.88)

    return FuzzyMatchBreakdown(
        name_similarity=name_sim,
        address_similarity=addr_sim,
        domain_match=domain_match,
        phone_match=phone_match,
        state_match=state_match,
        postal_match=postal_match,
        conflicting_domain=False,
        conflicting_country=False,
        combined_score=round(min(1.0, max(0.0, normalized_score)), 4),
    )
