"""Pure preflight for a future transactional projection inbox."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class ProjectionAction(StrEnum):
    HOLD_INVALID = "hold_invalid"
    HOLD_AUTHORITY = "hold_authority"
    HOLD_GAP = "hold_gap"
    HOLD_CONFLICT = "hold_conflict"
    IGNORE_OLD = "ignore_old"
    IGNORE_DUPLICATE = "ignore_duplicate"
    APPLY_CANDIDATE = "apply_candidate"


@dataclass(frozen=True, slots=True)
class ProjectionCursor:
    scope: str
    canonical_id: str
    master_version: int
    last_operation_id: str | None
    last_receipt_id: str | None
    last_snapshot_ref: str | None
    suppression_epoch: int
    policy_version: str


@dataclass(frozen=True, slots=True)
class PublishedReference:
    scope: str
    canonical_id: str
    committed_version: int
    operation_id: str
    receipt_id: str
    snapshot_ref: str
    suppression_epoch: int
    policy_version: str


@dataclass(frozen=True, slots=True)
class ProjectionAuthority:
    """Caller-fetched state; false means no usable authority proof."""

    receipt_confirmed: bool
    policy_current: bool
    suppression_current: bool


def classify_projection_event(
    cursor: ProjectionCursor,
    event: PublishedReference,
    authority: ProjectionAuthority,
) -> ProjectionAction:
    """Classify an event; an apply candidate does not authorize a write.

    A future inbox transaction must refetch authority and atomically fence
    event ID, version, scope, suppression and projection mutation.
    """
    if (
        not isinstance(cursor, ProjectionCursor)
        or not isinstance(event, PublishedReference)
        or not isinstance(authority, ProjectionAuthority)
    ):
        return ProjectionAction.HOLD_INVALID
    if (
        any(
            not isinstance(value, str) or not value.strip()
            for value in (
                cursor.scope,
                cursor.canonical_id,
                cursor.policy_version,
                event.scope,
                event.canonical_id,
                event.operation_id,
                event.receipt_id,
                event.snapshot_ref,
                event.policy_version,
            )
        )
        or type(cursor.master_version) is not int
        or cursor.master_version < 0
        or type(event.committed_version) is not int
        or event.committed_version < 1
        or type(cursor.suppression_epoch) is not int
        or cursor.suppression_epoch < 0
        or type(event.suppression_epoch) is not int
        or event.suppression_epoch < 0
        or any(
            type(value) is not bool
            for value in (
                authority.receipt_confirmed,
                authority.policy_current,
                authority.suppression_current,
            )
        )
    ):
        return ProjectionAction.HOLD_INVALID
    if cursor.scope != event.scope or cursor.canonical_id != event.canonical_id:
        return ProjectionAction.HOLD_CONFLICT
    if event.committed_version < cursor.master_version:
        return ProjectionAction.IGNORE_OLD
    if event.committed_version == cursor.master_version:
        if (
            cursor.last_operation_id == event.operation_id
            and cursor.last_receipt_id == event.receipt_id
            and cursor.last_snapshot_ref == event.snapshot_ref
        ):
            return ProjectionAction.IGNORE_DUPLICATE
        return ProjectionAction.HOLD_CONFLICT
    if event.committed_version != cursor.master_version + 1:
        return ProjectionAction.HOLD_GAP
    if (
        not authority.receipt_confirmed
        or not authority.policy_current
        or not authority.suppression_current
        or event.suppression_epoch != cursor.suppression_epoch
        or event.policy_version != cursor.policy_version
    ):
        return ProjectionAction.HOLD_AUTHORITY
    return ProjectionAction.APPLY_CANDIDATE
