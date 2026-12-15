from pathlib import Path

import pytest

from dataextraction_infrastructure.security.authentication import AuthenticationError, validate_claims
from dataextraction_infrastructure.security.authorization import AuthorizationError, require_scopes
from dataextraction_infrastructure.storage.local_storage import (
    ArtifactConflictError,
    ArtifactTooLargeError,
    LocalArtifactStore,
    StoragePathError,
)
from dataextraction_infrastructure.observability.logging import JsonFormatter
import logging
import json


def test_claim_validation_accepts_expected_audience() -> None:
    claims = {"sub": "subject-1", "iss": "issuer", "aud": ["client", "other"], "exp": 100}
    identity = validate_claims(claims, issuer="issuer", audience="client", now=99)
    assert identity.subject == "subject-1"
    with pytest.raises(AuthenticationError):
        validate_claims(claims, issuer="issuer", audience="client", now=100)


def test_scope_check_does_not_disclose_missing_scope() -> None:
    require_scopes({"read"}, {"read"})
    with pytest.raises(AuthorizationError):
        require_scopes({"read"}, {"write"})


def test_local_store_is_atomic_and_path_safe(tmp_path: Path) -> None:
    store = LocalArtifactStore(tmp_path / "artifacts", max_artifact_bytes=16)
    path = store.put("tenant/item.bin", b"payload")
    assert path.read_bytes() == b"payload"
    assert store.put("tenant/item.bin", b"payload") == path
    with pytest.raises(ArtifactConflictError):
        store.put("tenant/item.bin", b"changed")
    assert path.read_bytes() == b"payload"
    with pytest.raises(ArtifactTooLargeError):
        store.put("tenant/large.bin", b"x" * 17)
    path.write_bytes(b"x" * 17)
    with pytest.raises(ArtifactTooLargeError):
        store.get("tenant/item.bin")
    with pytest.raises(StoragePathError):
        store.put("../outside", b"nope")
    with pytest.raises(StoragePathError):
        store.put("tenant\\outside", b"nope")
    with pytest.raises(StoragePathError):
        store.put("tenant/../outside", b"nope")
    with pytest.raises(StoragePathError):
        store.put("C:relative", b"nope")


def test_local_store_requires_explicit_positive_size_limit(tmp_path: Path) -> None:
    for limit in (0, True, 1.5):
        with pytest.raises(ValueError, match="positive"):
            LocalArtifactStore(tmp_path / "artifacts", max_artifact_bytes=limit)


def test_json_formatter_redacts_context() -> None:
    record = logging.LogRecord("test", logging.INFO, __file__, 1, "sensitive value", (), None)
    record.event = "request.completed"
    record.context = {
        "request_id": "11111111-1111-4111-8111-111111111111",
        "token": "sensitive value",
        "email": "sensitive value",
        "job_id": "sensitive value",
    }
    payload = json.loads(JsonFormatter().format(record))
    assert payload["event"] == "request.completed"
    assert payload["context"] == {"request_id": "11111111-1111-4111-8111-111111111111"}
    assert "sensitive value" not in json.dumps(payload)


def test_json_formatter_does_not_emit_unstructured_message_or_traceback() -> None:
    record = logging.LogRecord("test", logging.ERROR, __file__, 1, "sensitive value", (), None)
    try:
        raise ValueError("sensitive value")
    except ValueError:
        import sys

        record.exc_info = sys.exc_info()
    payload = json.loads(JsonFormatter().format(record))
    assert payload["event"] == "unstructured_log"
    assert payload["exception_type"] == "ValueError"
    assert "sensitive value" not in json.dumps(payload)
