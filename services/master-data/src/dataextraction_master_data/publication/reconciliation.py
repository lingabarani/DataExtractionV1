"""Classify Stage 6 commit evidence before any recovery side effect."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class ReconciliationAction(StrEnum):
    HOLD_UNKNOWN_COMMIT = "hold_unknown_commit"
    HOLD_INCONSISTENT_EVIDENCE = "hold_inconsistent_evidence"
    CONFIRM_RECEIPT = "confirm_receipt"
    REPAIR_PROJECTION = "repair_projection"
    RECONCILED = "reconciled"


@dataclass(frozen=True, slots=True)
class CommitEvidence:
    """Caller-fetched observations; no field alone authorizes a write."""

    expected_master_version: int
    operation_id: str
    receipt_operation_id: str | None
    receipt_snapshot: str | None
    receipt_version: int | None
    catalog_operation_id: str | None
    catalog_snapshot: str | None
    catalog_version: int | None
    projected_version: int | None


def classify_commit_evidence(evidence: CommitEvidence) -> ReconciliationAction:
    """Require actual catalog/receipt agreement before projection recovery.

    A catalog-only commit needs a verified receipt; a missing catalog is not
    proof that an upload or commit can safely be repeated.
    """
    if (
        not evidence.operation_id
        or evidence.expected_master_version < 0
        or (evidence.projected_version is not None and evidence.projected_version < 0)
    ):
        return ReconciliationAction.HOLD_INCONSISTENT_EVIDENCE
    receipt_complete = all(
        value is not None
        for value in (evidence.receipt_operation_id, evidence.receipt_snapshot, evidence.receipt_version)
    )
    catalog_complete = all(
        value is not None
        for value in (evidence.catalog_operation_id, evidence.catalog_snapshot, evidence.catalog_version)
    )
    if (
        any(
            value is not None
            for value in (evidence.receipt_operation_id, evidence.receipt_snapshot, evidence.receipt_version)
        )
        and not receipt_complete
    ):
        return ReconciliationAction.HOLD_INCONSISTENT_EVIDENCE
    if (
        any(
            value is not None
            for value in (evidence.catalog_operation_id, evidence.catalog_snapshot, evidence.catalog_version)
        )
        and not catalog_complete
    ):
        return ReconciliationAction.HOLD_INCONSISTENT_EVIDENCE
    if receipt_complete and evidence.receipt_operation_id != evidence.operation_id:
        return ReconciliationAction.HOLD_INCONSISTENT_EVIDENCE
    if catalog_complete and evidence.catalog_operation_id != evidence.operation_id:
        return ReconciliationAction.HOLD_INCONSISTENT_EVIDENCE
    if not catalog_complete:
        if receipt_complete or evidence.projected_version is not None:
            return ReconciliationAction.HOLD_INCONSISTENT_EVIDENCE
        return ReconciliationAction.HOLD_UNKNOWN_COMMIT
    if not evidence.catalog_snapshot or evidence.catalog_version != evidence.expected_master_version + 1:
        return ReconciliationAction.HOLD_INCONSISTENT_EVIDENCE
    if not receipt_complete:
        return ReconciliationAction.CONFIRM_RECEIPT
    if evidence.receipt_snapshot != evidence.catalog_snapshot or evidence.receipt_version != evidence.catalog_version:
        return ReconciliationAction.HOLD_INCONSISTENT_EVIDENCE
    if evidence.projected_version is None or evidence.projected_version < evidence.receipt_version:
        return ReconciliationAction.REPAIR_PROJECTION
    if evidence.projected_version > evidence.receipt_version:
        return ReconciliationAction.HOLD_INCONSISTENT_EVIDENCE
    return ReconciliationAction.RECONCILED
