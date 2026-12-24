"""
DataExtraction — Stage 3/5/6 Master Governance, Reversible Merges & Quarantine
=============================================================================
Implements:
  - Synthetic source exclusion (never publishing benchmark/test records)
  - Automated Stage 5 quality gates (without rejecting valid businesses lacking NAICS/SCIAN)
  - Reversible entity merges & split recovery (`entity_merge_history`)
  - Automated quarantine (`staging_dataextraction.quarantined_records`)
  - Controlled Stage 6 publication & Stage 7 PostgreSQL FTS projection sync
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from packages.infrastructure.config_manager import config_manager
from packages.infrastructure.structured_logger import get_structured_logger

logger = get_structured_logger("dataextraction.master_governance")


@dataclass(frozen=True)
class QualityGateResult:
    passed: bool
    overall_score: float
    reasons: tuple[str, ...]
    quarantine_required: bool


class MasterGovernanceEngine:
    """Automated quality gating, reversible merge/split, quarantine, and publication."""

    def __init__(self) -> None:
        self._cfg = config_manager.get_quality_gate_config()
        self._excluded_sources = {s.upper() for s in self._cfg["exclude_synthetic_sources"]}

    def evaluate_quality_gate(self, record: Dict[str, Any]) -> QualityGateResult:
        """
        Evaluate Stage 5 quality gates.
        Does NOT reject a valid business solely because an official industry code is absent.
        Excludes synthetic benchmark sources.
        """
        reasons: List[str] = []
        source = str(record.get("source") or record.get("source_id") or "").strip().upper()
        if source in self._excluded_sources:
            return QualityGateResult(
                passed=False,
                overall_score=0.0,
                reasons=("synthetic_source_excluded",),
                quarantine_required=True,
            )

        name = str(record.get("name") or record.get("company_name") or "").strip()
        if not name:
            reasons.append("missing_company_name")

        country = str(record.get("country_code") or record.get("country") or "").strip().upper()
        if not country:
            reasons.append("missing_country")

        score = 0.0
        if name:
            score += 0.35
        if country:
            score += 0.20
        if record.get("domain") or record.get("website"):
            score += 0.20
        if record.get("phone") or record.get("email"):
            score += 0.15
        if record.get("canonical_categories") or record.get("official_codes"):
            score += 0.10

        min_score = float(self._cfg["min_master_quality_score"])
        passed = not reasons and score >= min_score
        if not passed and not reasons:
            reasons.append(f"below_min_quality_score:{round(score, 3)}<{min_score}")

        return QualityGateResult(
            passed=passed,
            overall_score=round(score, 3),
            reasons=tuple(reasons),
            quarantine_required=not passed,
        )

    def quarantine_record(
        self,
        conn: Any,
        *,
        source_id: str,
        external_id: str,
        stage_name: str,
        reason_code: str,
        error_detail: str,
        payload: Dict[str, Any],
        tenant_id: str = "default",
    ) -> str:
        """Persist a failing record into `staging_dataextraction.quarantined_records`."""
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO staging_dataextraction.quarantined_records (
                    tenant_id, source_id, external_id, stage_name,
                    reason_code, error_detail, payload_json
                ) VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb)
                ON CONFLICT (source_id, external_id, stage_name, reason_code) DO UPDATE
                SET reprocess_attempts = staging_dataextraction.quarantined_records.reprocess_attempts + 1,
                    error_detail = EXCLUDED.error_detail,
                    updated_at = NOW()
                RETURNING id::text
                """,
                (
                    tenant_id,
                    source_id,
                    external_id,
                    stage_name,
                    reason_code,
                    error_detail[:2000],
                    json.dumps(payload, default=str),
                ),
            )
            qid = cur.fetchone()[0]
        conn.commit()
        logger.bind(source_id=source_id, external_id=external_id, reason=reason_code).warning(
            "Quarantined record"
        )
        return qid

    def record_reversible_merge(
        self,
        conn: Any,
        *,
        surviving_entity_id: str,
        merged_entity_id: str,
        match_probability: float,
        survivorship_rule: str,
        prior_snapshot: Dict[str, Any],
        tenant_id: str = "default",
    ) -> str:
        """Record an auditable, reversible entity merge event."""
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO master_dataextraction.entity_merge_history (
                    tenant_id, event_type, surviving_entity_id, merged_entity_id,
                    match_probability, survivorship_rule, prior_snapshot
                ) VALUES (%s, 'merge', %s, %s, %s, %s, %s::jsonb)
                RETURNING id::text
                """,
                (
                    tenant_id,
                    surviving_entity_id,
                    merged_entity_id,
                    float(match_probability),
                    survivorship_rule,
                    json.dumps(prior_snapshot, default=str),
                ),
            )
            event_id = cur.fetchone()[0]
        conn.commit()
        return event_id

    def split_or_unmerge(
        self,
        conn: Any,
        *,
        merge_event_id: str,
        surviving_entity_id: str,
        restored_entity_id: str,
        tenant_id: str = "default",
    ) -> str:
        """Reverse a prior merge without losing audit history."""
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO master_dataextraction.entity_merge_history (
                    tenant_id, event_type, surviving_entity_id, merged_entity_id,
                    survivorship_rule, prior_snapshot
                ) VALUES (%s, 'unmerge', %s, %s, 'automated_split_recovery', %s::jsonb)
                RETURNING id::text
                """,
                (
                    tenant_id,
                    surviving_entity_id,
                    restored_entity_id,
                    json.dumps({"reversed_merge_event_id": merge_event_id}),
                ),
            )
            split_id = cur.fetchone()[0]
            cur.execute(
                """
                UPDATE master_dataextraction.entity_merge_history
                SET reversed_by_event_id = %s::uuid
                WHERE id = %s::uuid
                """,
                (split_id, merge_event_id),
            )
        conn.commit()
        return split_id

    def sync_search_projection(
        self,
        conn: Any,
        *,
        canonical_entity_id: str,
        name: str,
        country_code: str,
        publication_version: str,
        aliases: Optional[List[str]] = None,
        state_code: Optional[str] = None,
        city: Optional[str] = None,
        domain: Optional[str] = None,
        canonical_categories: Optional[List[str]] = None,
        official_codes: Optional[List[str]] = None,
        overall_quality: float = 0.0,
        tenant_id: str = "default",
    ) -> None:
        """Upsert one deduplicated canonical entity into PostgreSQL FTS search projection."""
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO search_dataextraction.company_search_projection (
                    tenant_id, canonical_entity_id, name, aliases, country_code,
                    state_code, city, domain, canonical_categories, official_codes,
                    overall_quality, publication_version, updated_at
                ) VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW()
                )
                ON CONFLICT (tenant_id, canonical_entity_id) DO UPDATE
                SET name = EXCLUDED.name,
                    aliases = EXCLUDED.aliases,
                    country_code = EXCLUDED.country_code,
                    state_code = EXCLUDED.state_code,
                    city = EXCLUDED.city,
                    domain = EXCLUDED.domain,
                    canonical_categories = EXCLUDED.canonical_categories,
                    official_codes = EXCLUDED.official_codes,
                    overall_quality = EXCLUDED.overall_quality,
                    publication_version = EXCLUDED.publication_version,
                    updated_at = NOW()
                """,
                (
                    tenant_id,
                    canonical_entity_id,
                    name,
                    aliases or [],
                    country_code,
                    state_code,
                    city,
                    domain,
                    canonical_categories or [],
                    official_codes or [],
                    float(overall_quality),
                    publication_version,
                ),
            )
        conn.commit()


__all__ = ["MasterGovernanceEngine", "QualityGateResult"]
