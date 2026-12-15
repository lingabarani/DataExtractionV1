"""Stage 3 cluster constraints prevent bridge and hierarchy merges."""

import pytest

from dataextraction_entity_resolution.domain.merge_policy import (
    CannotLink,
    CannotLinkReason,
    ClusterMembers,
    GuardStatus,
    check_cluster_join,
)


def _cluster(scope: str, *record_ids: str) -> ClusterMembers:
    return ClusterMembers(scope, frozenset(record_ids))


def _constraint(left: str, right: str, reason=CannotLinkReason.REGISTRATION_CONFLICT):
    return CannotLink("tenant-a", left, right, reason, "fixture-evidence")


def _check(left, right, constraints=(), *, max_members=4, max_constraints=4):
    return check_cluster_join(
        left,
        right,
        constraints,
        max_members_per_cluster=max_members,
        max_constraints=max_constraints,
    )


def test_bridge_merge_is_blocked_by_cluster_wide_conflict():
    left = _cluster("tenant-a", "a", "b")
    right = _cluster("tenant-a", "c")
    conflict = _constraint("a", "c")
    result = _check(left, right, [conflict])
    assert result.status is GuardStatus.BLOCKED
    assert result.blocking_constraints == (conflict,)


def test_hierarchy_and_existing_internal_conflicts_are_blocked():
    parent = _cluster("tenant-a", "parent")
    branch = _cluster("tenant-a", "branch")
    assert (
        _check(parent, branch, [_constraint("parent", "branch", CannotLinkReason.HIERARCHY)]).status
        is GuardStatus.BLOCKED
    )
    assert _check(_cluster("tenant-a", "a", "b"), branch, [_constraint("a", "b")]).status is GuardStatus.BLOCKED


def test_empty_constraint_result_is_only_a_clear_guard_check():
    result = _check(_cluster("tenant-a", "a"), _cluster("tenant-a", "b"))
    assert result.status is GuardStatus.CLEAR
    assert result.blocking_constraints == ()


def test_cross_scope_overlap_and_budget_defer():
    left = _cluster("tenant-a", "a")
    right = _cluster("tenant-a", "b")
    assert _check(left, _cluster("tenant-b", "b")).status is GuardStatus.DEFERRED
    assert _check(left, _cluster("tenant-a", "a", "b")).status is GuardStatus.DEFERRED
    assert _check(_cluster("tenant-a", "a", "c"), right, max_members=1).status is GuardStatus.DEFERRED
    assert (
        _check(left, right, [_constraint("a", "b"), _constraint("a", "c")], max_constraints=1).status
        is GuardStatus.DEFERRED
    )
    foreign = CannotLink("tenant-b", "a", "b", CannotLinkReason.EXPLICIT, "fixture-evidence")
    assert _check(left, right, [foreign]).status is GuardStatus.DEFERRED


def test_invalid_constraints_and_limits_are_rejected():
    with pytest.raises(ValueError, match="distinct"):
        _constraint("a", "a")
    with pytest.raises(ValueError, match="immutable"):
        ClusterMembers("tenant-a", {"a"})
    with pytest.raises(ValueError, match="positive"):
        _check(_cluster("tenant-a", "a"), _cluster("tenant-a", "b"), max_constraints=0)
