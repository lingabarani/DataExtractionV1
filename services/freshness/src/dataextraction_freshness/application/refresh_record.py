"""Pure freshness classification and failed-attempt bookkeeping."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime

from dataextraction_freshness.domain.entities import (
    FieldFreshnessState,
    FreshnessStatus,
    _aware,
)


def classify_field_freshness(state: FieldFreshnessState, *, as_of: datetime) -> FreshnessStatus:
    """Classify a supplied policy snapshot; never certify a published value."""
    if as_of is None:
        raise ValueError("as_of must be timezone-aware")
    _aware(as_of, "as_of")
    if state.suppressed:
        return FreshnessStatus.SUPPRESSED
    if (
        state.last_success_at is None
        or state.next_due_at is None
        or state.evidence_hash is None
        or state.last_success_at > as_of
        or state.next_due_at < state.last_success_at
    ):
        return FreshnessStatus.UNKNOWN
    if as_of >= state.next_due_at:
        return FreshnessStatus.DUE
    return FreshnessStatus.CURRENT


def record_failed_attempt(
    state: FieldFreshnessState,
    *,
    attempted_at: datetime,
    next_recheck_at: datetime,
) -> FieldFreshnessState:
    """Keep last successful proof and policy due time intact after failure."""
    if attempted_at is None or next_recheck_at is None:
        raise ValueError("Attempt and recheck times must be timezone-aware")
    _aware(attempted_at, "attempted_at")
    _aware(next_recheck_at, "next_recheck_at")
    if next_recheck_at <= attempted_at:
        raise ValueError("Next recheck must follow the failed attempt")
    if state.last_attempt_at is not None and attempted_at < state.last_attempt_at:
        raise ValueError("Failed attempt cannot predate the recorded attempt")
    return replace(state, last_attempt_at=attempted_at, next_recheck_at=next_recheck_at)
