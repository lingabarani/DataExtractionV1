"""Continuous Freshness Monitoring, Change Detection & Controlled Republication Service."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from packages.agents.stage_5_validation import Stage5ValidationService
from packages.agents.stage_6_publication import (
    LakePublisherProtocol,
    Stage6PublicationService,
)
from packages.agents.stage_7_serving.projection import Stage7ProjectionService
from packages.core.logging import get_logger
from packages.database.models import CanonicalOrganization, MasterCompanyRecord, RawObservation
from packages.database.repositories import (
    AuditProvenanceRepository,
    FreshnessRepository,
)
from packages.integrations.s3 import ObjectStoreProtocol

_logger = get_logger("packages.services.freshness.monitor")


@dataclass(frozen=True)
class FreshnessScanSummary:
    """Metrics emitted by a Continuous Freshness & Change Intelligence scan."""

    run_id: str
    monitors_evaluated: int
    due_or_stale_count: int
    changes_detected_count: int
    revalidated_approved_count: int
    republished_version: str | None


class ContinuousFreshnessService:
    """Monitors freshness outside the 7 batch stages & triggers controlled updates."""

    def __init__(
        self,
        *,
        stage5_service: Stage5ValidationService | None = None,
        object_store: ObjectStoreProtocol | None = None,
        ducklake_adapter: LakePublisherProtocol | None = None,
        projection_service: Stage7ProjectionService | None = None,
    ) -> None:
        self._stage5 = stage5_service or Stage5ValidationService()
        self._object_store = object_store
        self._ducklake_adapter = ducklake_adapter
        self._projection = projection_service or Stage7ProjectionService()

    def _compute_org_diff(
        self,
        org: CanonicalOrganization,
        master: MasterCompanyRecord,
    ) -> list[dict[str, Any]]:
        diffs: list[dict[str, Any]] = []
        field_pairs = (
            ("canonical_name", master.canonical_name, org.canonical_name),
            ("primary_domain", master.primary_domain, org.primary_domain),
            ("normalized_phone", master.normalized_phone, org.normalized_phone),
            ("state_code", master.state_code, org.state_code),
            ("city", master.city, org.city),
            ("postal_code", master.postal_code, org.postal_code),
            ("primary_industry", master.primary_industry, org.primary_industry),
            ("taxonomy_code", master.taxonomy_code, org.taxonomy_code),
        )
        for fname, old_val, new_val in field_pairs:
            if (old_val or "") != (new_val or ""):
                diffs.append({"field": fname, "old": old_val, "new": new_val})
        return diffs

    def scan_and_reconcile_changes(
        self,
        session: Session,
        *,
        run_id: str,
        refresh_interval_days: int = 30,
        max_age_days: int = 180,
        trigger_controlled_republication: bool = True,
        reference_time: datetime | None = None,
        limit: int = 200,
    ) -> FreshnessScanSummary:
        """Scan published master records for staleness & field diffs outside Stages 1-7."""
        now = reference_time or datetime.now(timezone.utc)
        fresh_repo = FreshnessRepository(session)
        audit_repo = AuditProvenanceRepository(session)

        masters = list(
            session.scalars(
                select(MasterCompanyRecord)
                .where(MasterCompanyRecord.publication_status == "active")
                .order_by(MasterCompanyRecord.published_at.asc())
                .limit(limit)
            ).all()
        )
        if not masters:
            return FreshnessScanSummary(
                run_id=run_id,
                monitors_evaluated=0,
                due_or_stale_count=0,
                changes_detected_count=0,
                revalidated_approved_count=0,
                republished_version=None,
            )

        org_uuids = [m.canonical_org_uuid for m in masters]
        org_by_uuid = {
            o.id: o
            for o in session.scalars(
                select(CanonicalOrganization).where(CanonicalOrganization.id.in_(org_uuids))
            ).all()
        }

        due_count = 0
        changes_detected = 0
        changed_org_uuids: list[UUID] = []
        created_change_events: list[Any] = []

        for master in masters:
            org = org_by_uuid.get(master.canonical_org_uuid)
            if org is None:
                continue

            pub_at = master.published_at
            if pub_at.tzinfo is None:
                pub_at = pub_at.replace(tzinfo=timezone.utc)
            age_days = max(0.0, (now - pub_at).total_seconds() / 86400.0)
            diffs = self._compute_org_diff(org, master)

            # Check if any newer raw observation exists since last publication
            has_newer_raw = session.scalar(
                select(RawObservation.id).where(RawObservation.collected_at > pub_at).limit(1)
            ) is not None

            if diffs:
                status = "change_detected"
                changes_detected += 1
                changed_org_uuids.append(org.id)
                evt = fresh_repo.record_change_event(
                    canonical_org_uuid=org.id,
                    canonical_org_id=org.canonical_org_id,
                    change_type="field_update_detected",
                    severity="high" if any(d["field"] in {"primary_domain", "canonical_name"} for d in diffs) else "medium",
                    changed_fields=diffs,
                    revalidation_triggered=trigger_controlled_republication,
                )
                created_change_events.append(evt)
            elif age_days >= refresh_interval_days or has_newer_raw:
                status = "due_for_recheck"
                due_count += 1
            else:
                status = "fresh"

            fresh_repo.upsert_monitor(
                canonical_org_uuid=org.id,
                canonical_org_id=org.canonical_org_id,
                snapshot_sha256=master.record_sha256,
                refresh_interval_days=refresh_interval_days,
                staleness_status=status,
                checked_at=now,
                increment_recheck=True,
            )

        reval_approved = 0
        repub_version: str | None = None

        if trigger_controlled_republication and changed_org_uuids:
            val_summary = self._stage5.validate_organizations(
                session,
                run_id=f"{run_id}-reval",
                canonical_org_uuids=changed_org_uuids,
                max_age_days=max_age_days,
                is_revalidation=True,
                reference_time=now,
            )
            reval_approved = val_summary.approved_count
            if reval_approved > 0 and self._object_store is not None:
                stage6 = Stage6PublicationService(
                    object_store=self._object_store,
                    ducklake_adapter=self._ducklake_adapter,
                )
                pub_summary = stage6.publish_trusted_master(
                    session,
                    run_id=f"{run_id}-repub",
                    canonical_org_uuids=changed_org_uuids,
                    idempotency_key=f"freshness-repub-{run_id}",
                )
                repub_version = pub_summary.publication_version
                if repub_version:
                    for evt in created_change_events:
                        evt.republished_version = repub_version
                if pub_summary.published_org_count > 0:
                    self._projection.project_from_master(
                        session,
                        run_id=f"{run_id}-proj",
                        canonical_org_uuids=changed_org_uuids,
                    )

        audit_repo.record_event(
            actor="freshness_service",
            action="freshness_scan_completed",
            resource_type="freshness_monitor",
            correlation_id=run_id,
            metadata_json={
                "monitors_evaluated": len(masters),
                "due_or_stale_count": due_count,
                "changes_detected_count": changes_detected,
                "revalidated_approved_count": reval_approved,
                "republished_version": repub_version,
            },
        )
        _logger.info(
            "Continuous freshness scan completed",
            extra={
                "correlation_id": run_id,
                "metadata": {
                    "monitors_evaluated": len(masters),
                    "due_or_stale_count": due_count,
                    "changes_detected_count": changes_detected,
                    "republished_version": repub_version,
                },
            },
        )
        return FreshnessScanSummary(
            run_id=run_id,
            monitors_evaluated=len(masters),
            due_or_stale_count=due_count,
            changes_detected_count=changes_detected,
            revalidated_approved_count=reval_approved,
            republished_version=repub_version,
        )
