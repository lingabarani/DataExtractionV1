"""Pure deterministic outcome decisions for Temporal replay orchestration."""
from __future__ import annotations
from typing import Any


def governance_outcome(payload: dict[str, Any], result: dict[str, Any]) -> tuple[str, str]:
    if (result.get("outcome") == "QUARANTINED" and result.get("quarantine_id")
            and str(result.get("org_id")) == str(payload["org_id"])):
        return "QUARANTINED", "Quarantine persistence confirmed"
    return "REPROCESS_REQUIRED", "Full quality and publication not confirmed"
