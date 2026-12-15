"""Bounded pre-merge checks for known cluster contradictions."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Sequence


class CannotLinkReason(StrEnum):
    REGISTRATION_CONFLICT = "registration_conflict"
    HIERARCHY = "hierarchy"
    EXPLICIT = "explicit"


@dataclass(frozen=True, slots=True)
class ClusterMembers:
    scope: str
    record_ids: frozenset[str]

    def __post_init__(self) -> None:
        if not self.scope.strip() or not isinstance(self.record_ids, frozenset):
            raise ValueError("Cluster requires scope and immutable members")
        if not self.record_ids or any(not isinstance(item, str) or not item.strip() for item in self.record_ids):
            raise ValueError("Cluster members must be nonblank IDs")


@dataclass(frozen=True, slots=True)
class CannotLink:
    scope: str
    left_id: str
    right_id: str
    reason: CannotLinkReason
    evidence_ref: str

    def __post_init__(self) -> None:
        if not all((self.scope.strip(), self.left_id.strip(), self.right_id.strip(), self.evidence_ref.strip())):
            raise ValueError("Cannot-link constraint requires scope, members and evidence")
        if self.left_id == self.right_id or not isinstance(self.reason, CannotLinkReason):
            raise ValueError("Cannot-link constraint requires distinct members and known reason")


class GuardStatus(StrEnum):
    CLEAR = "clear"
    BLOCKED = "blocked"
    DEFERRED = "deferred"


@dataclass(frozen=True, slots=True)
class ClusterGuardResult:
    status: GuardStatus
    blocking_constraints: tuple[CannotLink, ...]


def check_cluster_join(
    left: ClusterMembers,
    right: ClusterMembers,
    constraints: Sequence[CannotLink],
    *,
    max_members_per_cluster: int,
    max_constraints: int,
) -> ClusterGuardResult:
    """Check supplied constraints across two clusters; CLEAR is not merge approval.

    The caller must load the complete current constraints for the members from
    its repository and fence concurrent cluster changes before acting.
    """
    if min(max_members_per_cluster, max_constraints) < 1:
        raise ValueError("Cluster guard limits must be positive")
    if left.scope != right.scope or left.record_ids & right.record_ids:
        return ClusterGuardResult(GuardStatus.DEFERRED, ())
    if (
        len(left.record_ids) > max_members_per_cluster
        or len(right.record_ids) > max_members_per_cluster
        or len(constraints) > max_constraints
    ):
        return ClusterGuardResult(GuardStatus.DEFERRED, ())
    if any(not isinstance(item, CannotLink) or item.scope != left.scope for item in constraints):
        return ClusterGuardResult(GuardStatus.DEFERRED, ())

    combined = left.record_ids | right.record_ids
    blocking = tuple(
        constraint for constraint in constraints if constraint.left_id in combined and constraint.right_id in combined
    )
    return ClusterGuardResult(GuardStatus.BLOCKED if blocking else GuardStatus.CLEAR, blocking)
