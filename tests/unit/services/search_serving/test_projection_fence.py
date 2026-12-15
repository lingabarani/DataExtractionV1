"""Candidate projection events must not bypass version or authority fences."""

from dataclasses import replace

from dataextraction_search_serving.projection.projection_writer import (
    ProjectionAction,
    ProjectionAuthority,
    ProjectionCursor,
    PublishedReference,
    classify_projection_event,
)


def _cursor() -> ProjectionCursor:
    return ProjectionCursor("tenant-1", "company-1", 1, "op-1", "receipt-1", "snapshot-1", 3, "policy-1")


def _event() -> PublishedReference:
    return PublishedReference("tenant-1", "company-1", 2, "op-2", "receipt-2", "snapshot-2", 3, "policy-1")


def _authority() -> ProjectionAuthority:
    return ProjectionAuthority(True, True, True)


def test_matching_next_version_is_only_an_apply_candidate() -> None:
    assert classify_projection_event(_cursor(), _event(), _authority()) is ProjectionAction.APPLY_CANDIDATE


def test_same_version_duplicate_requires_exact_receipt_and_snapshot() -> None:
    cursor = _cursor()
    event = replace(
        _event(), committed_version=1, operation_id="op-1", receipt_id="receipt-1", snapshot_ref="snapshot-1"
    )
    assert classify_projection_event(cursor, event, _authority()) is ProjectionAction.IGNORE_DUPLICATE
    assert (
        classify_projection_event(cursor, replace(event, receipt_id="receipt-other"), _authority())
        is ProjectionAction.HOLD_CONFLICT
    )


def test_out_of_order_and_gap_do_not_apply() -> None:
    assert (
        classify_projection_event(_cursor(), replace(_event(), committed_version=3), _authority())
        is ProjectionAction.HOLD_GAP
    )
    assert (
        classify_projection_event(replace(_cursor(), master_version=3), _event(), _authority())
        is ProjectionAction.IGNORE_OLD
    )


def test_scope_or_identity_conflict_is_held() -> None:
    for change in ({"scope": "tenant-2"}, {"canonical_id": "company-2"}):
        assert (
            classify_projection_event(_cursor(), replace(_event(), **change), _authority())
            is ProjectionAction.HOLD_CONFLICT
        )


def test_receipt_policy_and_suppression_fences_are_required() -> None:
    for authority in (
        ProjectionAuthority(False, True, True),
        ProjectionAuthority(True, False, True),
        ProjectionAuthority(True, True, False),
    ):
        assert classify_projection_event(_cursor(), _event(), authority) is ProjectionAction.HOLD_AUTHORITY
    assert (
        classify_projection_event(_cursor(), replace(_event(), suppression_epoch=4), _authority())
        is ProjectionAction.HOLD_AUTHORITY
    )
    assert (
        classify_projection_event(_cursor(), replace(_event(), policy_version="policy-2"), _authority())
        is ProjectionAction.HOLD_AUTHORITY
    )


def test_invalid_event_metadata_is_held() -> None:
    assert (
        classify_projection_event(_cursor(), replace(_event(), committed_version=True), _authority())
        is ProjectionAction.HOLD_INVALID
    )
    assert (
        classify_projection_event(_cursor(), replace(_event(), receipt_id=""), _authority())
        is ProjectionAction.HOLD_INVALID
    )
