"""Stage 3 registration signals do not themselves authorize a merge."""

import pytest

from dataextraction_entity_resolution.matching import (
    RegistrationEvidence,
    RegistrationOutcome,
    RegistrationSignal,
    compare_registrations,
)


def _registration(namespace: str, value: str) -> RegistrationSignal:
    return RegistrationSignal(namespace, value, "fixture-evidence", "fixture-policy-v1")


def _evidence(scope: str, *registrations: RegistrationSignal) -> RegistrationEvidence:
    return RegistrationEvidence(scope, registrations)


def test_matching_registration_is_evidence_but_missing_namespace_is_unknown():
    left = _evidence("tenant-a", _registration("US:registration", "123"))
    exact = compare_registrations(left, _evidence("tenant-a", _registration("US:registration", "123")))
    assert exact.outcome is RegistrationOutcome.EXACT
    assert exact.matching_namespaces == ("US:registration",)
    assert compare_registrations(left, _evidence("tenant-a")).outcome is RegistrationOutcome.UNKNOWN
    assert (
        compare_registrations(left, _evidence("tenant-a", _registration("MX:registration", "123"))).outcome
        is RegistrationOutcome.UNKNOWN
    )


def test_conflict_overrides_exact_registration_in_another_namespace():
    left = _evidence("tenant-a", _registration("US:registration", "123"), _registration("US:tax", "same"))
    right = _evidence("tenant-a", _registration("US:registration", "456"), _registration("US:tax", "same"))
    result = compare_registrations(left, right)
    assert result.outcome is RegistrationOutcome.CONFLICT
    assert result.conflicting_namespaces == ("US:registration",)
    assert result.matching_namespaces == ("US:tax",)


def test_cross_scope_values_are_never_compared():
    left = _evidence("tenant-a", _registration("US:registration", "123"))
    right = _evidence("tenant-b", _registration("US:registration", "123"))
    result = compare_registrations(left, right)
    assert result.outcome is RegistrationOutcome.OUT_OF_SCOPE
    assert result.matching_namespaces == result.conflicting_namespaces == ()


def test_missing_reference_or_ambiguous_inputs_fail_before_comparison():
    with pytest.raises(ValueError, match="evidence"):
        RegistrationSignal("US:registration", "123", " ", "v1")
    with pytest.raises(ValueError, match="ambiguous"):
        _evidence(
            "tenant-a",
            _registration("US:registration", "123"),
            _registration("US:registration", "456"),
        )
    with pytest.raises(ValueError, match="immutable"):
        RegistrationEvidence("tenant-a", [_registration("US:registration", "123")])
