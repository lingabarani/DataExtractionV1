"""Reusable multi-dimensional data quality scoring helpers."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class QualityWeights:
    """Weights across field completeness, provenance, freshness, and contact evidence."""

    field_weight: float = 0.35
    provenance_weight: float = 0.25
    freshness_weight: float = 0.20
    contact_weight: float = 0.20


@dataclass(frozen=True)
class QualityScoreBreakdown:
    """Normalized [0.0, 1.0] scores across each validation dimension."""

    overall_score: float
    field_score: float
    provenance_score: float
    freshness_score: float
    contact_score: float
    duplicate_penalty: float


def compute_quality_score(
    *,
    field_score: float,
    provenance_score: float,
    freshness_score: float,
    contact_score: float,
    duplicate_check_passed: bool = True,
    weights: QualityWeights | None = None,
) -> QualityScoreBreakdown:
    """Compute bounded weighted quality score with explicit duplicate conflict penalty."""
    w = weights or QualityWeights()
    clamped_field = max(0.0, min(1.0, field_score))
    clamped_prov = max(0.0, min(1.0, provenance_score))
    clamped_fresh = max(0.0, min(1.0, freshness_score))
    clamped_contact = max(0.0, min(1.0, contact_score))

    raw_total = (
        clamped_field * w.field_weight
        + clamped_prov * w.provenance_weight
        + clamped_fresh * w.freshness_weight
        + clamped_contact * w.contact_weight
    )
    penalty = 0.0 if duplicate_check_passed else 0.35
    overall = round(max(0.0, min(1.0, raw_total - penalty)), 4)

    return QualityScoreBreakdown(
        overall_score=overall,
        field_score=round(clamped_field, 4),
        provenance_score=round(clamped_prov, 4),
        freshness_score=round(clamped_fresh, 4),
        contact_score=round(clamped_contact, 4),
        duplicate_penalty=penalty,
    )
