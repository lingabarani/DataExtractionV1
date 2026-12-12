"""Stage 5 freshness & retention SLA verification."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone


@dataclass(frozen=True)
class FreshnessCheckOutcome:
    """Result of evaluating observation recency against SLA and source retention."""

    passed: bool
    freshness_score: float
    age_days: float
    effective_max_age_days: int
    failed_rules: tuple[str, ...]
    warnings: tuple[str, ...]


def _as_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def check_organization_freshness(
    *,
    newest_observed_at: datetime | None,
    fallback_updated_at: datetime | None,
    max_age_days: int = 180,
    retention_days: int = 365,
    reference_time: datetime | None = None,
) -> FreshnessCheckOutcome:
    """Score observation freshness in [0.0, 1.0] and flag records exceeding SLA/retention."""
    now = _as_utc(reference_time) or datetime.now(timezone.utc)
    ref_dt = _as_utc(newest_observed_at) or _as_utc(fallback_updated_at)
    effective_limit = max(1, min(max_age_days, retention_days))

    if ref_dt is None:
        return FreshnessCheckOutcome(
            passed=False,
            freshness_score=0.0,
            age_days=float(effective_limit + 1),
            effective_max_age_days=effective_limit,
            failed_rules=("RULE_FRESHNESS_TIMESTAMP_MISSING",),
            warnings=(),
        )

    age_days = max(0.0, (now - ref_dt).total_seconds() / 86400.0)
    if age_days > effective_limit:
        return FreshnessCheckOutcome(
            passed=False,
            freshness_score=0.0,
            age_days=round(age_days, 2),
            effective_max_age_days=effective_limit,
            failed_rules=("RULE_FRESHNESS_EXPIRED",),
            warnings=(),
        )

    if age_days <= 30.0:
        score = 1.0
    else:
        decay_span = max(1.0, float(effective_limit - 30))
        score = max(0.5, 1.0 - 0.5 * ((age_days - 30.0) / decay_span))

    warnings: tuple[str, ...] = (
        ("WARN_APPROACHING_STALENESS",) if age_days > effective_limit * 0.8 else ()
    )
    return FreshnessCheckOutcome(
        passed=True,
        freshness_score=round(score, 4),
        age_days=round(age_days, 2),
        effective_max_age_days=effective_limit,
        failed_rules=(),
        warnings=warnings,
    )
