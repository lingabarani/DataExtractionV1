"""Operational events do not carry raw source or contact values."""

import json
import logging

import pytest

from dataextraction_observability.logging import log_stage2_extraction


def test_stage2_event_contains_only_fingerprints_counts_and_reason_codes(caplog):
    logger = logging.getLogger("test.stage2.safe")
    with caplog.at_level(logging.WARNING, logger=logger.name):
        log_stage2_extraction(
            logger,
            scope="private-tenant",
            artifact_ref="private-artifact",
            candidate_count=0,
            issues=("malformed_jsonld",),
        )
    payload = json.loads(caplog.records[-1].message)
    assert payload["event"] == "stage2_extraction"
    assert payload["candidate_count"] == 0
    assert payload["issues"] == ["malformed_jsonld"]
    assert "private-tenant" not in caplog.records[-1].message
    assert "private-artifact" not in caplog.records[-1].message


def test_arbitrary_issue_or_invalid_count_is_rejected():
    logger = logging.getLogger("test.stage2.invalid")
    with pytest.raises(ValueError, match="Unrecognized"):
        log_stage2_extraction(
            logger, scope="scope", artifact_ref="artifact", candidate_count=0, issues=("email@example.com",)
        )
    with pytest.raises(ValueError, match="nonnegative"):
        log_stage2_extraction(logger, scope="scope", artifact_ref="artifact", candidate_count=-1, issues=())
