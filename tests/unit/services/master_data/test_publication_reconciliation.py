"""Stage 6 evidence classification at recovery boundaries."""

from dataclasses import replace

import pytest

from dataextraction_master_data.publication.reconciliation import (
    CommitEvidence,
    ReconciliationAction,
    classify_commit_evidence,
)


def complete_evidence() -> CommitEvidence:
    return CommitEvidence(
        expected_master_version=4,
        operation_id="op-1",
        receipt_operation_id="op-1",
        receipt_snapshot="snapshot-5",
        receipt_version=5,
        catalog_operation_id="op-1",
        catalog_snapshot="snapshot-5",
        catalog_version=5,
        projected_version=5,
    )


def test_matching_commit_receipt_and_projection_are_reconciled():
    assert classify_commit_evidence(complete_evidence()) is ReconciliationAction.RECONCILED


def test_missing_catalog_is_unknown_commit_not_retry_authority():
    evidence = replace(
        complete_evidence(),
        receipt_operation_id=None,
        receipt_snapshot=None,
        receipt_version=None,
        catalog_operation_id=None,
        catalog_snapshot=None,
        catalog_version=None,
        projected_version=None,
    )
    assert classify_commit_evidence(evidence) is ReconciliationAction.HOLD_UNKNOWN_COMMIT


def test_catalog_commit_without_receipt_requires_confirmation():
    evidence = replace(
        complete_evidence(),
        receipt_operation_id=None,
        receipt_snapshot=None,
        receipt_version=None,
        projected_version=None,
    )
    assert classify_commit_evidence(evidence) is ReconciliationAction.CONFIRM_RECEIPT


@pytest.mark.parametrize("projected_version", [None, 4])
def test_confirmed_commit_with_lagging_projection_requests_repair(projected_version):
    evidence = replace(complete_evidence(), projected_version=projected_version)
    assert classify_commit_evidence(evidence) is ReconciliationAction.REPAIR_PROJECTION


@pytest.mark.parametrize(
    "change",
    [
        {"receipt_snapshot": "different"},
        {"receipt_version": 6},
        {"receipt_operation_id": "op-2"},
        {"catalog_operation_id": "op-2"},
        {"catalog_version": 7},
        {"projected_version": 6},
        {"catalog_snapshot": None},
        {"receipt_snapshot": None},
        {"catalog_operation_id": None, "catalog_snapshot": None, "catalog_version": None},
    ],
)
def test_inconsistent_evidence_is_held(change):
    assert (
        classify_commit_evidence(replace(complete_evidence(), **change))
        is ReconciliationAction.HOLD_INCONSISTENT_EVIDENCE
    )
