"""Repository for Continuous Freshness monitors and Change Detection events."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

from sqlalchemy import select

from packages.database.models.freshness import ChangeDetectionEvent, FreshnessMonitorPolicy
from packages.database.repositories.base import BaseRepository


class FreshnessRepository(BaseRepository[FreshnessMonitorPolicy]):
    """Manages per-entity freshness schedules and field-level change detection events."""

    model = FreshnessMonitorPolicy

    def upsert_monitor(
        self,
        *,
        canonical_org_uuid: UUID,
        canonical_org_id: str,
        snapshot_sha256: str,
        refresh_interval_days: int = 30,
        staleness_status: str = "fresh",
        checked_at: datetime | None = None,
        increment_recheck: bool = False,
    ) -> FreshnessMonitorPolicy:
        now = checked_at or datetime.now(timezone.utc)
        next_at = now + timedelta(days=max(1, refresh_interval_days))
        existing = self.session.scalar(
            select(FreshnessMonitorPolicy).where(
                FreshnessMonitorPolicy.canonical_org_uuid == canonical_org_uuid
            )
        )
        if existing is not None:
            existing.canonical_org_id = canonical_org_id
            existing.refresh_interval_days = refresh_interval_days
            existing.staleness_status = staleness_status
            existing.last_snapshot_sha256 = snapshot_sha256
            existing.last_checked_at = now
            existing.next_recheck_at = next_at
            if increment_recheck:
                existing.recheck_count += 1
            self.session.flush()
            return existing

        row = FreshnessMonitorPolicy(
            canonical_org_uuid=canonical_org_uuid,
            canonical_org_id=canonical_org_id,
            refresh_interval_days=refresh_interval_days,
            staleness_status=staleness_status,
            last_snapshot_sha256=snapshot_sha256,
            last_checked_at=now,
            next_recheck_at=next_at,
            recheck_count=1 if increment_recheck else 0,
        )
        return self.add(row)

    def list_due_monitors(
        self,
        *,
        as_of: datetime | None = None,
        limit: int = 100,
    ) -> list[FreshnessMonitorPolicy]:
        cutoff = as_of or datetime.now(timezone.utc)
        stmt = (
            select(FreshnessMonitorPolicy)
            .where(FreshnessMonitorPolicy.next_recheck_at <= cutoff)
            .order_by(FreshnessMonitorPolicy.next_recheck_at.asc())
            .limit(limit)
        )
        return list(self.session.scalars(stmt).all())

    def record_change_event(
        self,
        *,
        canonical_org_uuid: UUID,
        canonical_org_id: str,
        change_type: str,
        severity: str,
        changed_fields: list[dict[str, Any]],
        revalidation_triggered: bool = False,
        republished_version: str | None = None,
    ) -> ChangeDetectionEvent:
        row = ChangeDetectionEvent(
            canonical_org_uuid=canonical_org_uuid,
            canonical_org_id=canonical_org_id,
            change_type=change_type,
            severity=severity,
            changed_fields_json=list(changed_fields),
            revalidation_triggered=revalidation_triggered,
            republished_version=republished_version,
            detected_at=datetime.now(timezone.utc),
        )
        self.session.add(row)
        self.session.flush()
        return row

    def list_recent_changes(self, *, limit: int = 50) -> list[ChangeDetectionEvent]:
        stmt = (
            select(ChangeDetectionEvent)
            .order_by(ChangeDetectionEvent.detected_at.desc())
            .limit(limit)
        )
        return list(self.session.scalars(stmt).all())
