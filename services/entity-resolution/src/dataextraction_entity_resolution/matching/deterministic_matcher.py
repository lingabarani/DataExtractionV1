"""Deterministic registration signals, without an automatic merge decision."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


@dataclass(frozen=True, slots=True)
class RegistrationSignal:
    """A registration value and reference for separate evidence validation."""

    namespace: str
    value: str
    evidence_ref: str
    policy_version: str

    def __post_init__(self) -> None:
        if not all(
            (self.namespace.strip(), self.value.strip(), self.evidence_ref.strip(), self.policy_version.strip())
        ):
            raise ValueError("Registration requires namespace, value, evidence and policy version")


@dataclass(frozen=True, slots=True)
class RegistrationEvidence:
    scope: str
    registrations: tuple[RegistrationSignal, ...]

    def __post_init__(self) -> None:
        if not self.scope.strip() or not isinstance(self.registrations, tuple):
            raise ValueError("Registration evidence requires scope and immutable registrations")
        if any(not isinstance(item, RegistrationSignal) for item in self.registrations):
            raise ValueError("Registration evidence contains an invalid signal")
        namespaces = [item.namespace for item in self.registrations]
        if len(namespaces) != len(set(namespaces)):
            raise ValueError("Multiple registrations in one namespace are ambiguous")


class RegistrationOutcome(StrEnum):
    EXACT = "exact"
    CONFLICT = "conflict"
    UNKNOWN = "unknown"
    OUT_OF_SCOPE = "out_of_scope"


@dataclass(frozen=True, slots=True)
class RegistrationComparison:
    outcome: RegistrationOutcome
    matching_namespaces: tuple[str, ...]
    conflicting_namespaces: tuple[str, ...]


def compare_registrations(
    left: RegistrationEvidence,
    right: RegistrationEvidence,
) -> RegistrationComparison:
    """Classify shared namespaces; contradiction always outranks exact evidence.

    A matching registration is evidence for downstream policy, not permission to
    merge. Missing namespaces never count as agreement or contradiction.
    """
    if left.scope != right.scope:
        return RegistrationComparison(RegistrationOutcome.OUT_OF_SCOPE, (), ())
    first = {item.namespace: item.value for item in left.registrations}
    second = {item.namespace: item.value for item in right.registrations}
    shared = first.keys() & second.keys()
    matching = tuple(sorted(namespace for namespace in shared if first[namespace] == second[namespace]))
    conflicting = tuple(sorted(namespace for namespace in shared if first[namespace] != second[namespace]))
    if conflicting:
        outcome = RegistrationOutcome.CONFLICT
    elif matching:
        outcome = RegistrationOutcome.EXACT
    else:
        outcome = RegistrationOutcome.UNKNOWN
    return RegistrationComparison(outcome, matching, conflicting)
