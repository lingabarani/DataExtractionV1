"""Repository for Stage 5 ValidationResult and QuarantineRecord persistence."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from sqlalchemy import select

from packages.database.models.validation import QuarantineRecord, ValidationResult
from packages.database.repositories.base import BaseRepository


class ValidationQualityRepository(BaseRepository[ValidationResult]):
    """Manages unified validation verdicts, publication eligibility, and quarantine state."""

    model = ValidationResult

    def get_for_org(
        self,
        canonical_org_uuid: UUID,
        *,
        validation_version: str = "5.0.0",
    ) -> ValidationResult | None:
        stmt = select(ValidationResult).where(
            ValidationResult.canonical_org_uuid == canonical_org_uuid,
            ValidationResult.validation_version == validation_version,
        )
        return self.session.scalar(stmt)

    def get_latest_for_org(self, canonical_org_uuid: UUID) -> ValidationResult | None:
        stmt = (
            select(ValidationResult)
            .where(ValidationResult.canonical_org_uuid == canonical_org_uuid)
            .order_by(ValidationResult.validated_at.desc())
            .limit(1)
        )
        return self.session.scalar(stmt)

    def list_approved_for_publication(self, *, limit: int = 250) -> list[ValidationResult]:
        stmt = (
            select(ValidationResult)
            .where(
                ValidationResult.approved_for_publication.is_(True),
                ValidationResult.decision == "approved",
            )
            .order_by(ValidationResult.validated_at.asc())
            .limit(limit)
        )
        return list(self.session.scalars(stmt).all())

    def upsert_validation_result(
        self,
        *,
        canonical_org_uuid: UUID,
        run_id: str,
        validation_version: str,
        decision: str,
        approved_for_publication: bool,
        quality_score: float,
        field_score: float,
        provenance_score: float,
        freshness_score: float,
        contact_score: float,
        duplicate_check_passed: bool,
        freshness_passed: bool,
        provenance_passed: bool,
        failed_rules: list[str],
        warnings: list[str],
        field_checks: dict[str, Any],
        duplicate_conflicts: list[dict[str, Any]],
        increment_revalidation: bool = False,
    ) -> ValidationResult:
        now = datetime.now(timezone.utc)
        existing = self.get_for_org(canonical_org_uuid, validation_version=validation_version)
        if existing is not None:
            existing.run_id = run_id
            existing.decision = decision
            existing.approved_for_publication = approved_for_publication and decision == "approved"
            existing.quality_score = quality_score
            existing.field_score = field_score
            existing.provenance_score = provenance_score
            existing.freshness_score = freshness_score
            existing.contact_score = contact_score
            existing.duplicate_check_passed = duplicate_check_passed
            existing.freshness_passed = freshness_passed
            existing.provenance_passed = provenance_passed
            existing.failed_rules_json = list(failed_rules)
            existing.warnings_json = list(warnings)
            existing.field_checks_json = dict(field_checks)
            existing.duplicate_conflicts_json = list(duplicate_conflicts)
            if increment_revalidation:
                existing.revalidation_count += 1
            existing.validated_at = now
            self.session.flush()
            return existing

        row = ValidationResult(
            canonical_org_uuid=canonical_org_uuid,
            run_id=run_id,
            validation_version=validation_version,
            decision=decision,
            approved_for_publication=approved_for_publication and decision == "approved",
            quality_score=quality_score,
            field_score=field_score,
            provenance_score=provenance_score,
            freshness_score=freshness_score,
            contact_score=contact_score,
            duplicate_check_passed=duplicate_check_passed,
            freshness_passed=freshness_passed,
            provenance_passed=provenance_passed,
            failed_rules_json=list(failed_rules),
            warnings_json=list(warnings),
            field_checks_json=dict(field_checks),
            duplicate_conflicts_json=list(duplicate_conflicts),
            revalidation_count=1 if increment_revalidation else 0,
            validated_at=now,
        )
        self.session.add(row)
        self.session.flush()
        return row

    def get_quarantine_for_org(self, canonical_org_uuid: UUID) -> QuarantineRecord | None:
        stmt = select(QuarantineRecord).where(
            QuarantineRecord.canonical_org_uuid == canonical_org_uuid
        )
        return self.session.scalar(stmt)

    def list_active_quarantined(self, *, limit: int = 250) -> list[QuarantineRecord]:
        stmt = (
            select(QuarantineRecord)
            .where(QuarantineRecord.status == "quarantined")
            .order_by(QuarantineRecord.quarantined_at.asc())
            .limit(limit)
        )
        return list(self.session.scalars(stmt).all())

    def upsert_quarantine_record(
        self,
        *,
        canonical_org_uuid: UUID,
        validation_result_id: UUID | None,
        quarantine_reason: str,
        severity: str,
        status: str,
        failed_rules: list[str],
        quarantine_artifact_uri: str | None = None,
        increment_attempts: bool = False,
        resolution_notes: str | None = None,
    ) -> QuarantineRecord:
        now = datetime.now(timezone.utc)
        existing = self.get_quarantine_for_org(canonical_org_uuid)
        if existing is not None:
            existing.validation_result_id = validation_result_id
            existing.quarantine_reason = quarantine_reason
            existing.severity = severity
            existing.status = status
            existing.failed_rules_json = list(failed_rules)
            existing.quarantine_artifact_uri = (
                quarantine_artifact_uri or existing.quarantine_artifact_uri
            )
            if increment_attempts:
                existing.revalidation_attempts += 1
            if status in {"revalidated_approved", "resolved"}:
                existing.resolved_at = now
                existing.resolution_notes = resolution_notes
            else:
                existing.resolved_at = None
                existing.quarantined_at = now
            self.session.flush()
            return existing

        row = QuarantineRecord(
            canonical_org_uuid=canonical_org_uuid,
            validation_result_id=validation_result_id,
            quarantine_reason=quarantine_reason,
            severity=severity,
            status=status,
            failed_rules_json=list(failed_rules),
            quarantine_artifact_uri=quarantine_artifact_uri,
            revalidation_attempts=1 if increment_attempts else 0,
            quarantined_at=now,
            resolved_at=now if status in {"revalidated_approved", "resolved"} else None,
            resolution_notes=resolution_notes,
        )
        self.session.add(row)
        self.session.flush()
        return row
