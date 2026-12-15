"""Machine-readable target contract smoke tests."""

from __future__ import annotations

import json
from pathlib import Path
from uuid import uuid4

import yaml
from jsonschema import Draft202012Validator, FormatChecker


ROOT = Path(__file__).resolve().parents[2]


def test_json_contracts_are_non_empty_and_closed():
    paths = [
        ROOT / "contracts/event_envelope.json",
        ROOT / "contracts/events/v1/observation_collected.json",
        ROOT / "contracts/events/v1/validation_completed.json",
        ROOT / "contracts/events/v1/master_published.json",
        ROOT / "contracts/records/raw_observation.json",
        ROOT / "contracts/manifests/evidence_manifest.json",
        ROOT / "contracts/manifests/publication_manifest.json",
    ]
    for path in paths:
        payload = json.loads(path.read_text(encoding="utf-8"))
        assert payload["type"] == "object"
        assert payload["additionalProperties"] is False
        assert payload["required"]
        assert payload["properties"]


def test_openapi_contract_has_versioned_components():
    payload = yaml.safe_load((ROOT / "contracts/api/openapi.yaml").read_text(encoding="utf-8"))
    assert payload["openapi"] == "3.1.0"
    assert payload["paths"] == {}
    assert set(payload["components"]["schemas"]) >= {"Error", "JobReference", "CursorPage"}


def test_event_envelope_requires_policy_and_matching_scope():
    schema = json.loads((ROOT / "contracts/event_envelope.json").read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    validator = Draft202012Validator(schema, format_checker=FormatChecker())
    event = {
        "event_id": str(uuid4()),
        "event_type": "observation_collected",
        "schema_version": "v1",
        "producer": "discovery",
        "aggregate_type": "observation",
        "aggregate_id": "fixture-observation",
        "aggregate_version": 1,
        "scope_type": "tenant",
        "tenant_id": "fixture-tenant",
        "policy_version": "fixture-policy-v1",
        "occurred_at": "2026-12-11T00:00:00Z",
        "operation_id": "fixture-operation",
        "correlation_id": "fixture-correlation",
        "classification": "internal",
        "payload_ref": "fixture-artifact-ref",
    }
    assert validator.is_valid(event)
    assert validator.is_valid({**event, "scope_type": "workspace", "workspace_id": "fixture-workspace"})
    assert validator.is_valid({**event, "scope_type": "system"})

    for invalid in (
        {key: value for key, value in event.items() if key != "scope_type"},
        {key: value for key, value in event.items() if key != "policy_version"},
        {key: value for key, value in event.items() if key != "tenant_id"},
        {**event, "scope_type": "workspace"},
        {**event, "scope_type": "tenant", "tenant_id": ""},
        {**event, "event_id": "not-a-uuid"},
        {**event, "unexpected": "unapproved"},
    ):
        assert not validator.is_valid(invalid)


def test_stage_handoff_payloads_require_references_and_committed_versions():
    fixtures = {
        "observation_collected": {
            "observation_id": "fixture-observation",
            "source_id": "fixture-source",
            "source_policy_version": "fixture-policy-v1",
            "observation_hash": "a" * 64,
            "artifact_ref": "fixture-artifact-ref",
            "artifact_checksum": "b" * 64,
            "collected_at": "2026-12-11T00:00:00Z",
        },
        "master_published": {
            "canonical_id": "fixture-canonical",
            "committed_version": 2,
            "operation_id": "fixture-operation",
            "receipt_id": "fixture-receipt",
            "snapshot_ref": "fixture-snapshot-ref",
            "scope": "fixture-tenant",
            "policy_version": "fixture-policy-v1",
            "suppression_epoch": 0,
            "committed_at": "2026-12-11T00:00:00Z",
        },
    }
    for event_type, valid in fixtures.items():
        schema = json.loads((ROOT / "contracts/events/v1" / f"{event_type}.json").read_text(encoding="utf-8"))
        Draft202012Validator.check_schema(schema)
        validator = Draft202012Validator(schema, format_checker=FormatChecker())
        assert validator.is_valid(valid)
        for key in schema["required"]:
            assert not validator.is_valid({name: value for name, value in valid.items() if name != key})
        assert not validator.is_valid({**valid, "contact_email": "private@example.invalid"})

    observation = fixtures["observation_collected"]
    publication = fixtures["master_published"]
    observation_schema = json.loads(
        (ROOT / "contracts/events/v1/observation_collected.json").read_text(encoding="utf-8")
    )
    publication_schema = json.loads((ROOT / "contracts/events/v1/master_published.json").read_text(encoding="utf-8"))
    assert not Draft202012Validator(observation_schema).is_valid({**observation, "artifact_checksum": "bad"})
    assert not Draft202012Validator(publication_schema).is_valid({**publication, "committed_version": 0})


def test_validation_handoff_requires_fenced_approval_only_for_publishable_decisions():
    schema = json.loads((ROOT / "contracts/events/v1/validation_completed.json").read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    validator = Draft202012Validator(schema, format_checker=FormatChecker())
    decision = {
        "decision_id": "fixture-decision",
        "scope": "fixture-tenant",
        "canonical_id": "fixture-canonical",
        "decision": "approved",
        "identity_version": 2,
        "claim_versions": {"fixture-claim": 3},
        "expected_master_version": 1,
        "source_policy_versions": {"fixture-source": "v2"},
        "policy_version": "fixture-validation-v1",
        "suppression_epoch": 4,
        "eligible_fields": ["name"],
        "manifest_refs": ["fixture-evidence-manifest"],
        "reason_codes": [],
        "decided_at": "2026-12-13T00:00:00Z",
        "approval_id": "fixture-approval",
        "expires_at": "2026-12-14T00:00:00Z",
    }
    assert validator.is_valid(decision)
    assert validator.is_valid({**decision, "decision": "partial"})
    rejected = {key: value for key, value in decision.items() if key not in {"approval_id", "expires_at"}}
    rejected["decision"] = "rejected"
    rejected["eligible_fields"] = []
    rejected["manifest_refs"] = []
    rejected["reason_codes"] = ["source_rights_denied"]
    assert validator.is_valid(rejected)

    for invalid in (
        {key: value for key, value in decision.items() if key != "approval_id"},
        {key: value for key, value in decision.items() if key != "expires_at"},
        {**decision, "eligible_fields": []},
        {**decision, "manifest_refs": []},
        {**decision, "identity_version": 0},
        {**decision, "claim_versions": {}},
        {**decision, "claim_versions": {"fixture-claim": 0}},
        {**decision, "source_policy_versions": {}},
        {**decision, "expires_at": "not-a-date"},
        {**decision, "contact_email": "private@example.invalid"},
        {**rejected, "approval_id": "invalid-approval"},
    ):
        assert not validator.is_valid(invalid)
