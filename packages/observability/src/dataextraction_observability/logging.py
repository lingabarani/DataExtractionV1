"""Minimal structured operational events without raw source or contact data."""

from __future__ import annotations

import json
import logging
from hashlib import sha256
from typing import Iterable


_ALLOWED_ISSUES = frozenset({"invalid_utf8", "malformed_jsonld", "no_organization_candidate"})


def log_stage2_extraction(
    logger: logging.Logger,
    *,
    scope: str,
    artifact_ref: str,
    candidate_count: int,
    issues: Iterable[str],
) -> None:
    """Emit only fingerprints, counts and enumerated Stage 2 reason codes."""
    if not isinstance(logger, logging.Logger):
        raise TypeError("A configured logger is required")
    if not isinstance(scope, str) or not scope or not isinstance(artifact_ref, str) or not artifact_ref:
        raise ValueError("Scope and artifact reference are required")
    if type(candidate_count) is not int or candidate_count < 0:
        raise ValueError("Candidate count must be nonnegative")
    reason_codes = tuple(issues)
    if any(not isinstance(code, str) or code not in _ALLOWED_ISSUES for code in reason_codes):
        raise ValueError("Unrecognized extraction issue")
    if reason_codes and candidate_count:
        raise ValueError("Issues cannot accompany downstream candidates")
    payload = {
        "event": "stage2_extraction",
        "scope_fingerprint": sha256(scope.encode("utf-8")).hexdigest(),
        "artifact_fingerprint": sha256(artifact_ref.encode("utf-8")).hexdigest(),
        "candidate_count": candidate_count,
        "issues": reason_codes,
    }
    level = logging.WARNING if reason_codes else logging.INFO
    logger.log(level, json.dumps(payload, separators=(",", ":"), sort_keys=True))
