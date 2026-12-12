"""End-to-end Stage 5 Unified Validation, Quality Gate, Quarantine, and Revalidation."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from packages.agents.stage_5_validation.business_rules import evaluate_business_rules
from packages.agents.stage_5_validation.duplicate_checker import check_organization_duplicates
from packages.agents.stage_5_validation.field_validator import validate_organization_fields
from packages.agents.stage_5_validation.freshness_checker import check_organization_freshness
from packages.agents.stage_5_validation.provenance_checker import check_organization_provenance
from packages.agents.stage_5_validation.quarantine import QuarantineManager
from packages.core.config import REPO_ROOT
from packages.core.logging import get_logger
from packages.database.models import BusinessContact, CanonicalOrganization
from packages.database.repositories import (
    AuditProvenanceRepository,
    SuppressionRepository,
    ValidationQualityRepository,
)

STAGE5_VALIDATION_VERSION = "5.0.0"

_logger = get_logger("packages.agents.stage_5_validation.pipeline")


@dataclass(frozen=True)
class Stage5ValidationSummary:
    """Summary metrics emitted by a Stage 5 validation or revalidation batch."""

    run_id: str
    validation_version: str
    organizations_evaluated: int
    approved_count: int
    quarantined_count: int
    rejected_count: int
    average_quality_score: float
    artifact_uri: str | None


class Stage5ValidationService:
    """Executes field, provenance, freshness, duplicate, and rule gates prior to publication."""

    def __init__(
        self,
        *,
        staging_root: Path | None = None,
        quarantine_root: Path | None = None,
        validation_version: str = STAGE5_VALIDATION_VERSION,
    ) -> None:
        base_staging = (staging_root or (REPO_ROOT / "data" / "staging")).resolve()
        self._validation_dir = (base_staging / "validation").resolve()
        self._validation_dir.mkdir(parents=True, exist_ok=True)
        q_root = (quarantine_root or (REPO_ROOT / "data" / "quarantine")).resolve()
        self._quarantine = QuarantineManager(quarantine_root=q_root)
        self.validation_version = validation_version

    def _compute_contact_support(
        self,
        session: Session,
        org: CanonicalOrganization,
    ) -> tuple[float, bool, bool]:
        contacts = list(
            session.scalars(
                select(BusinessContact).where(
                    BusinessContact.canonical_org_uuid == org.id,
                    BusinessContact.is_suppressed.is_(False),
                )
            ).all()
        )
        suppressed = False
        if org.primary_domain:
            suppressed = SuppressionRepository(session).is_suppressed(
                identifier=org.primary_domain,
                identifier_type="domain",
            )

        has_evidence = bool(org.primary_domain or org.normalized_phone or contacts)
        if not contacts:
            fallback = 0.55 if (org.primary_domain and org.normalized_phone) else (
                0.40 if (org.primary_domain or org.normalized_phone) else 0.0
            )
            return fallback, has_evidence, suppressed

        verified_contacts = [c for c in contacts if c.validation_status == "verified"]
        max_conf = max(c.confidence_score for c in contacts)
        bonus = 0.15 if len(verified_contacts) >= 2 else (0.10 if verified_contacts else 0.0)
        return round(min(1.0, max_conf * 0.85 + bonus), 4), has_evidence, suppressed

    def validate_organizations(
        self,
        session: Session,
        *,
        run_id: str,
        canonical_org_uuids: list[UUID] | None = None,
        limit: int = 250,
        min_approval_score: float = 0.60,
        max_age_days: int = 180,
        is_revalidation: bool = False,
        reference_time: datetime | None = None,
    ) -> Stage5ValidationSummary:
        """Evaluate canonical organizations and persist verdicts and quarantine records."""
        stmt = (
            select(CanonicalOrganization)
            .where(CanonicalOrganization.status == "active")
            .order_by(CanonicalOrganization.created_at.asc())
            .limit(limit)
        )
        if canonical_org_uuids is not None:
            if not canonical_org_uuids:
                return Stage5ValidationSummary(
                    run_id=run_id,
                    validation_version=self.validation_version,
                    organizations_evaluated=0,
                    approved_count=0,
                    quarantined_count=0,
                    rejected_count=0,
                    average_quality_score=0.0,
                    artifact_uri=None,
                )
            stmt = select(CanonicalOrganization).where(
                CanonicalOrganization.id.in_(canonical_org_uuids),
                CanonicalOrganization.status == "active",
            )

        orgs = list(session.scalars(stmt).all())
        repo = ValidationQualityRepository(session)
        audit = AuditProvenanceRepository(session)

        approved = 0
        quarantined = 0
        rejected = 0
        score_sum = 0.0
        manifest_rows: list[dict[str, Any]] = []

        for org in orgs:
            field_res = validate_organization_fields(org)
            prov_res = check_organization_provenance(session, org)
            fresh_res = check_organization_freshness(
                newest_observed_at=prov_res.newest_collected_at,
                fallback_updated_at=org.updated_at,
                max_age_days=max_age_days,
                retention_days=prov_res.effective_retention_days,
                reference_time=reference_time,
            )
            dup_res = check_organization_duplicates(session, org)
            contact_score, has_evidence, domain_suppressed = self._compute_contact_support(
                session, org
            )

            verdict = evaluate_business_rules(
                field_outcome=field_res,
                provenance_outcome=prov_res,
                freshness_outcome=fresh_res,
                duplicate_outcome=dup_res,
                contact_score=contact_score,
                has_website_or_contact=has_evidence,
                domain_suppressed=domain_suppressed,
                min_approval_score=min_approval_score,
            )

            val_row = repo.upsert_validation_result(
                canonical_org_uuid=org.id,
                run_id=run_id,
                validation_version=self.validation_version,
                decision=verdict.decision,
                approved_for_publication=verdict.approved_for_publication,
                quality_score=verdict.score_breakdown.overall_score,
                field_score=verdict.score_breakdown.field_score,
                provenance_score=verdict.score_breakdown.provenance_score,
                freshness_score=verdict.score_breakdown.freshness_score,
                contact_score=verdict.score_breakdown.contact_score,
                duplicate_check_passed=dup_res.passed,
                freshness_passed=fresh_res.passed,
                provenance_passed=prov_res.passed,
                failed_rules=list(verdict.failed_rules),
                warnings=list(verdict.warnings),
                field_checks=field_res.checks,
                duplicate_conflicts=list(dup_res.conflicts),
                increment_revalidation=is_revalidation,
            )

            self._quarantine.sync_verdict(
                session,
                org=org,
                validation_result=val_row,
                verdict=verdict,
                run_id=run_id,
                is_revalidation=is_revalidation,
            )

            if verdict.decision == "approved":
                approved += 1
                audit.record_event(
                    actor="stage_5_validation",
                    action="entity_approved_for_publication",
                    resource_type="canonical_organization",
                    resource_id=str(org.id),
                    correlation_id=run_id,
                    metadata_json={
                        "canonical_org_id": org.canonical_org_id,
                        "quality_score": verdict.score_breakdown.overall_score,
                    },
                )
            elif verdict.decision == "rejected":
                rejected += 1
            else:
                quarantined += 1

            score_sum += verdict.score_breakdown.overall_score
            manifest_rows.append(
                {
                    "canonical_org_uuid": str(org.id),
                    "canonical_org_id": org.canonical_org_id,
                    "decision": verdict.decision,
                    "approved_for_publication": verdict.approved_for_publication,
                    "quality_score": verdict.score_breakdown.overall_score,
                    "failed_rules": list(verdict.failed_rules),
                }
            )

        avg_score = round(score_sum / len(orgs), 4) if orgs else 0.0
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        safe_run = "".join(ch if ch.isalnum() or ch in "-_" else "_" for ch in run_id)
        artifact_path = self._validation_dir / f"stage5_{safe_run}_{ts}.json"
        artifact_path.write_text(
            json.dumps(
                {
                    "run_id": run_id,
                    "validation_version": self.validation_version,
                    "is_revalidation": is_revalidation,
                    "organizations_evaluated": len(orgs),
                    "approved_count": approved,
                    "quarantined_count": quarantined,
                    "rejected_count": rejected,
                    "average_quality_score": avg_score,
                    "results": manifest_rows,
                },
                indent=2,
            ),
            encoding="utf-8",
        )

        _logger.info(
            "Stage 5 unified validation batch completed",
            extra={
                "correlation_id": run_id,
                "metadata": {
                    "organizations_evaluated": len(orgs),
                    "approved_count": approved,
                    "quarantined_count": quarantined,
                    "rejected_count": rejected,
                    "average_quality_score": avg_score,
                },
            },
        )
        return Stage5ValidationSummary(
            run_id=run_id,
            validation_version=self.validation_version,
            organizations_evaluated=len(orgs),
            approved_count=approved,
            quarantined_count=quarantined,
            rejected_count=rejected,
            average_quality_score=avg_score,
            artifact_uri=str(artifact_path),
        )

    def revalidate_quarantined(
        self,
        session: Session,
        *,
        run_id: str,
        canonical_org_uuids: list[UUID] | None = None,
        limit: int = 100,
        min_approval_score: float = 0.60,
        max_age_days: int = 180,
        reference_time: datetime | None = None,
    ) -> Stage5ValidationSummary:
        """Re-evaluate active quarantined organizations after remediation or enrichment."""
        if canonical_org_uuids is not None:
            target_uuids = canonical_org_uuids
        else:
            q_records = ValidationQualityRepository(session).list_active_quarantined(limit=limit)
            target_uuids = [q.canonical_org_uuid for q in q_records]

        return self.validate_organizations(
            session,
            run_id=run_id,
            canonical_org_uuids=target_uuids,
            limit=limit,
            min_approval_score=min_approval_score,
            max_age_days=max_age_days,
            is_revalidation=True,
            reference_time=reference_time,
        )
