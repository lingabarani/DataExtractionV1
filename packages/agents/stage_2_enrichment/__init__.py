"""Evidence policies shared by Stage 2 application activities."""
from __future__ import annotations
from typing import Any


def observed_field_evidence(contacts: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """Build cross-verification inputs from observations, never from the candidate itself."""
    evidence: dict[str, list[dict[str, Any]]] = {
        "names": [], "phones": [], "emails": [], "addresses": [],
    }
    for contact in contacts:
        target = {"phone": "phones", "email": "emails"}.get(contact.get("contact_type"))
        if target and contact.get("value") and contact.get("source_url"):
            evidence[target].append({
                "value": contact["value"],
                "source_url": contact["source_url"],
                "snippet": contact["value"],
            })
    return evidence
