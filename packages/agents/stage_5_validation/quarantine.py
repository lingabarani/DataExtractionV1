"""Stage 5 quarantine persistence and immutable artifact snapshots."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy.orm import Session

from packages.agents.stage_5_validation.business_rules import ValidationVerdict
from packages.database.models import CanonicalOrganization, QuarantineRecord, ValidationResult
from packages.database.repositories import AuditProvenanceRepository, ValidationQualityRepository


class QuarantineManager:
    """Persists redacted quarantine records and JSON artifacts under data/quarantine/."""

    def __init__(self, *, quarantine_root: Path) -> None:
        self._quarantine_root = quarantine_root.resolve()
        self._quarantine_root.mkdir(parents=True, exist_ok=True)

    def _write_artifact(
        self,
        *,
        org: CanonicalOrganization,
        verdict: ValidationVerdict,
        run_id: str,
    ) -> str:
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        safe_id = "".join(ch if ch.isalnum() or ch in "-_" else "_" for ch in org.canonical_org_id)
        artifact_path = self._quarantine_root / f"quarantine_{safe_id}_{ts}.json"
        payload = {
            "run_id": run_id,
            "canonical_org_uuid": str(org.id),
            "canonical_org_id": org.canonical_org_id,
            "canonical_name": org.canonical_name,
            "country_code": org.country_code,
            "state_code": org.state_code,
            "primary_domain": org.primary_domain,
            "decision": verdict.decision,
            "severity": verdict.severity,
            "quality_score": verdict.score_breakdown.overall_score,
            "failed_rules": list(verdict.failed_rules),
            "warnings": list(verdict.warnings),
            "captured_at": datetime.now(timezone.utc).isoformat(),
        }
        artifact_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        return str(artifact_path)

    def sync_verdict(
        self,
        session: Session,
        *,
        org: CanonicalOrganization,
        validation_result: ValidationResult,
        verdict: ValidationVerdict,
        run_id: str,
        is_revalidation: bool = False,
    ) -> QuarantineRecord | None:
        """Create, update, or resolve QuarantineRecord matching the Stage 5 verdict."""
        repo = ValidationQualityRepository(session)
        audit = AuditProvenanceRepository(session)

        if verdict.decision == "approved":
            existing = repo.get_quarantine_for_org(org.id)
            if existing is None:
                return None
            resolved = repo.upsert_quarantine_record(
                canonical_org_uuid=org.id,
                validation_result_id=validation_result.id,
                quarantine_reason=existing.quarantine_reason,
                severity="none",
                status="revalidated_approved",
                failed_rules=[],
                increment_attempts=is_revalidation,
                resolution_notes=f"Approved during run {run_id}",
            )
            audit.record_event(
                actor="stage_5_validation",
                action="quarantine_resolved_approved",
                resource_type="canonical_organization",
                resource_id=str(org.id),
                correlation_id=run_id,
                metadata_json={"quality_score": verdict.score_breakdown.overall_score},
            )
            return resolved

        artifact_uri = self._write_artifact(org=org, verdict=verdict, run_id=run_id)
        primary_reason = verdict.failed_rules[0] if verdict.failed_rules else f"status:{verdict.decision}"
        status = "rejected" if verdict.decision == "rejected" else "quarantined"
        record = repo.upsert_quarantine_record(
            canonical_org_uuid=org.id,
            validation_result_id=validation_result.id,
            quarantine_reason=primary_reason,
            severity=verdict.severity,
            status=status,
            failed_rules=list(verdict.failed_rules),
            quarantine_artifact_uri=artifact_uri,
            increment_attempts=is_revalidation,
        )
        audit.record_event(
            actor="stage_5_validation",
            action=f"entity_{status}",
            resource_type="canonical_organization",
            resource_id=str(org.id),
            correlation_id=run_id,
            metadata_json={
                "quarantine_reason": primary_reason,
                "failed_rules": list(verdict.failed_rules),
                "quality_score": verdict.score_breakdown.overall_score,
            },
        )
        return record
