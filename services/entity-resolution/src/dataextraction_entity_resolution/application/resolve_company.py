"""Prepare evidence-linked Stage 2 claims for bounded Stage 3 lookup."""

from __future__ import annotations

from dataclasses import dataclass

from dataextraction_enrichment.public import CandidateClaim

from dataextraction_entity_resolution.matching import BlockingKey, BlockingKind
from dataextraction_entity_resolution.normalization import (
    host_from_website_candidate,
    normalize_company_name,
)


@dataclass(frozen=True, slots=True)
class PreparedCandidate:
    scope: str
    observation_id: str
    claims: tuple[CandidateClaim, ...]
    blocking_keys: frozenset[BlockingKey]
    unknown_claims: tuple[CandidateClaim, ...]


def prepare_candidate(
    claims: tuple[CandidateClaim, ...],
    *,
    max_claims: int,
    max_keys: int,
) -> PreparedCandidate:
    """Normalize candidate signals without deciding identity or source truth."""
    if any(type(limit) is not int or limit < 1 for limit in (max_claims, max_keys)):
        raise ValueError("Candidate limits must be positive integers")
    if not isinstance(claims, tuple) or not claims or len(claims) > max_claims:
        raise ValueError("A bounded nonempty claim tuple is required")
    if any(not isinstance(claim, CandidateClaim) for claim in claims):
        raise ValueError("Candidate handoff requires Stage 2 claims")
    first = claims[0]
    if any(claim.observation != first.observation for claim in claims):
        raise ValueError("Candidate claims must share scope and observation")
    keys: set[BlockingKey] = set()
    unknown: list[CandidateClaim] = []
    for claim in claims:
        if claim.field_name == "name":
            normalized = normalize_company_name(claim.original_value)
            kind = BlockingKind.NAME
        elif claim.field_name == "website_candidate":
            normalized = host_from_website_candidate(claim.original_value)
            kind = BlockingKind.DOMAIN
        else:
            normalized = None
            kind = None
        if normalized is None or kind is None:
            unknown.append(claim)
            continue
        keys.add(BlockingKey(kind, normalized))
        if len(keys) > max_keys:
            raise ValueError("Candidate blocking key limit exceeded")
    return PreparedCandidate(
        first.observation.scope,
        first.observation.observation_id,
        claims,
        frozenset(keys),
        tuple(unknown),
    )
