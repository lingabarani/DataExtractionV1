"""Failed checks cannot create false field-level freshness."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from hashlib import sha256

import pytest

from dataextraction_freshness.public import (
    FieldFreshnessState,
    FreshnessStatus,
    classify_field_freshness,
    record_failed_attempt,
)


NOW = datetime(2026, 12, 13, tzinfo=timezone.utc)
HASH = sha256(b"verified field evidence").hexdigest()


def state(**changes):
    values = dict(
        scope="tenant-1",
        canonical_id="company-1",
        field_name="name",
        policy_version="policy-v1",
        suppression_epoch=2,
        suppressed=False,
        last_success_at=NOW - timedelta(days=1),
        last_attempt_at=NOW - timedelta(days=1),
        next_due_at=NOW + timedelta(days=1),
        next_recheck_at=None,
        evidence_hash=HASH,
    )
    values.update(changes)
    return FieldFreshnessState(**values)


def test_current_due_and_unknown_are_field_specific():
    assert classify_field_freshness(state(), as_of=NOW) is FreshnessStatus.CURRENT
    assert classify_field_freshness(state(next_due_at=NOW), as_of=NOW) is FreshnessStatus.DUE
    for change in (
        {"last_success_at": None},
        {"last_success_at": NOW + timedelta(seconds=1)},
        {"next_due_at": None},
        {"evidence_hash": None},
        {"next_due_at": NOW - timedelta(days=2)},
    ):
        assert classify_field_freshness(state(**change), as_of=NOW) is FreshnessStatus.UNKNOWN


def test_suppression_denies_even_with_recent_success():
    assert classify_field_freshness(state(suppressed=True), as_of=NOW) is FreshnessStatus.SUPPRESSED


def test_failed_attempt_preserves_success_evidence_and_due_state():
    previous = state(next_due_at=NOW - timedelta(hours=1))
    updated = record_failed_attempt(previous, attempted_at=NOW, next_recheck_at=NOW + timedelta(minutes=10))
    assert updated.last_success_at == previous.last_success_at
    assert updated.evidence_hash == previous.evidence_hash
    assert updated.next_due_at == previous.next_due_at
    assert updated.last_attempt_at == NOW
    assert classify_field_freshness(updated, as_of=NOW) is FreshnessStatus.DUE


def test_failed_attempt_requires_monotonic_aware_times():
    previous = state()
    with pytest.raises(ValueError, match="follow"):
        record_failed_attempt(previous, attempted_at=NOW, next_recheck_at=NOW)
    with pytest.raises(ValueError, match="timezone-aware"):
        record_failed_attempt(previous, attempted_at=NOW.replace(tzinfo=None), next_recheck_at=NOW)
    with pytest.raises(ValueError, match="predate"):
        record_failed_attempt(
            replace(previous, last_attempt_at=NOW),
            attempted_at=NOW - timedelta(seconds=1),
            next_recheck_at=NOW + timedelta(seconds=1),
        )
