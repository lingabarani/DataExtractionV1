"""
Canonical Stage 1 Raw Observation Contract Builder & Validator.
===============================================================
Constructs and validates immutable observations matching
`contracts/records/raw_observation.json` (schema_version = "1.0.0").
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Any, Dict, Optional

SCHEMA_VERSION = "1.0.0"
VALID_ENTITY_TYPES = frozenset({"company", "location", "person", "filing", "poi", "batch"})
DEFAULT_POLICY_VERSION = "2026-12-22.v1"


def compute_content_hash(raw_payload: Any) -> str:
    """Returns canonical lowercase SHA-256 hex digest for a raw observation payload."""
    if isinstance(raw_payload, bytes):
        data = raw_payload
    elif isinstance(raw_payload, str):
        data = raw_payload.encode("utf-8")
    else:
        data = json.dumps(raw_payload, sort_keys=True, default=str, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(data).hexdigest()


def build_raw_observation(
    *,
    source_id: str,
    external_id: str,
    raw_payload: Dict[str, Any] | list[Any],
    artifact_ref: str,
    tenant_id: str = "default",
    source_policy_version: str = DEFAULT_POLICY_VERSION,
    entity_type: str = "company",
    run_id: Optional[str] = None,
    source_url: Optional[str] = None,
    collected_at: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Builds a validated canonical Stage 1 raw observation envelope."""
    ts = collected_at or datetime.now(timezone.utc)
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)

    record: Dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "tenant_id": str(tenant_id).strip(),
        "source_id": str(source_id).strip(),
        "external_id": str(external_id).strip(),
        "run_id": str(run_id) if run_id is not None else None,
        "entity_type": entity_type if entity_type in VALID_ENTITY_TYPES else "company",
        "content_hash": compute_content_hash(raw_payload),
        "artifact_ref": str(artifact_ref).strip(),
        "source_policy_version": str(source_policy_version).strip(),
        "source_url": str(source_url) if source_url else None,
        "collected_at": ts.isoformat(),
        "raw_payload": raw_payload,
    }
    validate_raw_observation(record)
    return record


def validate_raw_observation(record: Dict[str, Any]) -> None:
    """Validates required Stage 1 raw observation invariants without external deps."""
    required = (
        "schema_version",
        "tenant_id",
        "source_id",
        "external_id",
        "content_hash",
        "artifact_ref",
        "source_policy_version",
        "collected_at",
        "raw_payload",
    )
    missing = [k for k in required if k not in record or record[k] in (None, "")]
    if missing:
        raise ValueError(f"Raw observation missing required fields: {missing}")

    if record["schema_version"] != SCHEMA_VERSION:
        raise ValueError(f"Unsupported schema_version: {record['schema_version']!r}")

    digest = str(record["content_hash"])
    if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
        raise ValueError(f"Invalid SHA-256 content_hash: {digest!r}")

    if record.get("entity_type", "company") not in VALID_ENTITY_TYPES:
        raise ValueError(f"Invalid entity_type: {record.get('entity_type')!r}")

    if not isinstance(record["raw_payload"], (dict, list)):
        raise ValueError("raw_payload must be a dict or list")


def persist_unified_raw_observation(
    conn: Any,
    observation: Dict[str, Any],
    *,
    acquisition_metadata: Optional[Dict[str, Any]] = None,
    classification_metadata: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """
    Persist a validated canonical Stage 1 raw observation into
    `raw_dataextraction.scraper_payloads` without creating redundant raw tables.
    """
    validate_raw_observation(observation)
    envelope = {
        "schema_version": observation["schema_version"],
        "tenant_id": observation["tenant_id"],
        "source_id": observation["source_id"],
        "external_id": observation["external_id"],
        "run_id": observation.get("run_id"),
        "entity_type": observation.get("entity_type", "company"),
        "source_policy_version": observation["source_policy_version"],
        "source_url": observation.get("source_url"),
        "collected_at": observation["collected_at"],
        "acquisition_metadata": acquisition_metadata or {},
        "classification_metadata": classification_metadata or {},
        "raw_payload": observation["raw_payload"],
    }
    raw_body = json.dumps(envelope, sort_keys=True, default=str)
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO raw_dataextraction.scraper_payloads (
                source_name, natural_key, raw_body, s3_url, payload_hash, ingested_at
            ) VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            (
                observation["source_id"],
                observation["external_id"],
                raw_body,
                observation["artifact_ref"],
                observation["content_hash"],
                observation["collected_at"],
            ),
        )
    conn.commit()
    return {
        "source_id": observation["source_id"],
        "external_id": observation["external_id"],
        "content_hash": observation["content_hash"],
        "artifact_ref": observation["artifact_ref"],
    }


__all__ = [
    "SCHEMA_VERSION",
    "DEFAULT_POLICY_VERSION",
    "VALID_ENTITY_TYPES",
    "compute_content_hash",
    "build_raw_observation",
    "validate_raw_observation",
    "persist_unified_raw_observation",
]
