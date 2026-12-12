"""Candidate normalization extraction and multi-rule blocking for Stage 3 resolution."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from packages.agents.stage_3_identity.normalizers import (
    normalize_address,
    normalize_company_name,
    normalize_domain,
    normalize_phone,
)
from packages.database.models import EnrichedCompanyObservation, RawObservation


@dataclass(frozen=True)
class NormalizedEntityCandidate:
    """Unified Stage 3 matching view preserving full Stage 1/2 provenance identifiers."""

    unique_id: str
    observation_id: UUID
    enriched_observation_id: UUID | None
    source_id: UUID
    source_key: str
    source_channel: str
    external_record_id: str
    raw_name: str
    normalized_name: str
    normalized_domain: str | None
    normalized_phone: str | None
    normalized_address: str | None
    country_code: str | None
    state_code: str | None
    city: str | None
    postal_code: str | None
    primary_industry: str | None
    taxonomy_code: str | None
    website_url: str | None
    website_verified: bool
    source_confidence: float
    blocking_keys: tuple[str, ...] = field(default_factory=tuple)


def generate_blocking_keys(
    *,
    normalized_name: str,
    normalized_domain: str | None,
    normalized_phone: str | None,
    normalized_address: str | None,
    country_code: str | None,
    state_code: str | None,
    postal_code: str | None,
) -> tuple[str, ...]:
    """Generate deterministic candidate blocking keys avoiding quadratic cross-comparisons."""
    keys: list[str] = []
    ctry = (country_code or "XX").upper()
    st = (state_code or "XX").upper()

    if normalized_domain:
        keys.append(f"dom:{normalized_domain}")
    if normalized_phone:
        keys.append(f"ph:{normalized_phone}")

    compact = normalized_name.replace(" ", "")
    if compact:
        keys.append(f"alnum:{ctry}:{compact[:6]}")
    if normalized_name and st != "XX":
        keys.append(f"stname:{ctry}:{st}:{compact[:4]}")
    if postal_code and compact:
        keys.append(f"zip:{ctry}:{postal_code[:5]}:{compact[:3]}")

    # Token-level block on longest distinctive word (>=4 chars) for legal/punctuation variants
    tokens = [tok for tok in normalized_name.split() if len(tok) >= 4]
    if tokens:
        longest = max(tokens, key=len)
        keys.append(f"tok:{ctry}:{longest}")

    if normalized_address and st != "XX":
        addr_tokens = [tok for tok in normalized_address.split() if len(tok) >= 2]
        if addr_tokens:
            keys.append(f"addr:{ctry}:{st}:{'_'.join(addr_tokens[:2])}")

    # Preserve deterministic order without duplicates
    return tuple(dict.fromkeys(keys))


def build_candidate_from_observations(
    raw_obs: RawObservation,
    enriched: EnrichedCompanyObservation | None = None,
) -> NormalizedEntityCandidate:
    """Build a NormalizedEntityCandidate from Stage 1 RawObservation and optional Stage 2 row."""
    extracted: dict[str, Any] = dict(raw_obs.payload_json.get("extracted") or {})
    raw_part: dict[str, Any] = dict(raw_obs.payload_json.get("raw") or {})

    raw_name = str(
        (enriched.company_name if enriched and enriched.company_name else None)
        or extracted.get("business_name")
        or raw_part.get("business_name")
        or raw_part.get("company_name")
        or raw_part.get("Nombre")
        or raw_obs.external_record_id
    ).strip()

    country_code = (
        (enriched.enriched_payload_json.get("headquarters_country") if enriched else None)
        or raw_obs.country_code
        or extracted.get("country")
    )
    country_str = str(country_code).upper() if country_code else None

    state_code = (
        (enriched.enriched_payload_json.get("headquarters_state") if enriched else None)
        or raw_obs.state_code
        or extracted.get("state")
    )
    state_str = str(state_code).upper() if state_code else None

    raw_domain_candidate = (
        (enriched.canonical_domain if enriched and enriched.canonical_domain else None)
        or (enriched.website_url if enriched and enriched.website_url else None)
        or extracted.get("website")
        or raw_part.get("website")
    )
    domain = normalize_domain(str(raw_domain_candidate)) if raw_domain_candidate else None

    raw_phone = extracted.get("phone") or raw_part.get("phone")
    if not raw_phone and enriched:
        for contact in enriched.business_contacts_json:
            if isinstance(contact, dict) and contact.get("contact_type") == "phone":
                raw_phone = contact.get("value")
                break
    phone = normalize_phone(str(raw_phone) if raw_phone else None, country_code=country_str or "US")

    norm_addr = normalize_address(
        raw_address=str(extracted["address"]) if extracted.get("address") else None,
        city=(
            str(enriched.enriched_payload_json.get("headquarters_city"))
            if enriched and enriched.enriched_payload_json.get("headquarters_city")
            else (str(extracted["city"]) if extracted.get("city") else None)
        ),
        state=state_str,
        postal_code=str(extracted["postal_code"]) if extracted.get("postal_code") else None,
        country=country_str,
    )

    norm_name = normalize_company_name(raw_name)
    blocking_keys = generate_blocking_keys(
        normalized_name=norm_name,
        normalized_domain=domain,
        normalized_phone=phone,
        normalized_address=norm_addr.normalized_line or None,
        country_code=norm_addr.country_code,
        state_code=norm_addr.state_code,
        postal_code=norm_addr.postal_code,
    )

    return NormalizedEntityCandidate(
        unique_id=str(raw_obs.id),
        observation_id=raw_obs.id,
        enriched_observation_id=enriched.id if enriched else None,
        source_id=raw_obs.source_id,
        source_key=raw_obs.source_key,
        source_channel=raw_obs.source_channel,
        external_record_id=raw_obs.external_record_id,
        raw_name=raw_name,
        normalized_name=norm_name,
        normalized_domain=domain,
        normalized_phone=phone,
        normalized_address=norm_addr.normalized_line or None,
        country_code=norm_addr.country_code,
        state_code=norm_addr.state_code,
        city=norm_addr.city,
        postal_code=norm_addr.postal_code,
        primary_industry=enriched.primary_industry if enriched else extracted.get("category"),
        taxonomy_code=enriched.taxonomy_code if enriched else None,
        website_url=(
            (enriched.website_url if enriched and enriched.website_url else None)
            or (str(extracted["website"]) if extracted.get("website") else None)
        ),
        website_verified=bool(enriched and enriched.website_verified),
        source_confidence=float(enriched.overall_confidence) if enriched else 0.65,
        blocking_keys=blocking_keys,
    )


def build_candidate_pairs(
    candidates: list[NormalizedEntityCandidate],
) -> list[tuple[int, int, tuple[str, ...]]]:
    """Build deduplicated candidate index pairs sharing at least one blocking key."""
    buckets: dict[str, list[int]] = defaultdict(list)
    for idx, candidate in enumerate(candidates):
        for key in candidate.blocking_keys:
            buckets[key].append(idx)

    pair_reasons: dict[tuple[int, int], list[str]] = defaultdict(list)
    for key, indices in buckets.items():
        if len(indices) < 2 or len(indices) > 250:
            continue
        for pos_a in range(len(indices)):
            for pos_b in range(pos_a + 1, len(indices)):
                i, j = indices[pos_a], indices[pos_b]
                pair = (i, j) if i < j else (j, i)
                pair_reasons[pair].append(key)

    return [
        (i, j, tuple(dict.fromkeys(reasons)))
        for (i, j), reasons in sorted(pair_reasons.items())
    ]
