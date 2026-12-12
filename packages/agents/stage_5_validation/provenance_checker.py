"""Stage 5 source provenance and policy compliance verification."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import or_, select
from sqlalchemy.orm import Session

from packages.agents.stage_1_discovery.source_registry.policy import (
    assert_not_disallowed_source,
)
from packages.core.exceptions import SourcePolicyError
from packages.database.models import (
    CanonicalOrganization,
    FieldProvenance,
    OrganizationSourceLink,
    RawObservation,
    SourceDefinition,
    SourcePolicy,
)


@dataclass(frozen=True)
class ProvenanceCheckOutcome:
    """Result of checking source link lineage, approval policy, and banned sources."""

    passed: bool
    provenance_score: float
    active_links_count: int
    raw_observations_count: int
    approved_sources_count: int
    banned_source_detected: bool
    effective_retention_days: int
    newest_collected_at: datetime | None
    failed_rules: tuple[str, ...]
    warnings: tuple[str, ...]


def check_organization_provenance(
    session: Session,
    org: CanonicalOrganization,
    *,
    default_retention_days: int = 365,
) -> ProvenanceCheckOutcome:
    """Verify source links, raw observations, approved policies, and zero banned sources."""
    links = list(
        session.scalars(
            select(OrganizationSourceLink).where(
                OrganizationSourceLink.canonical_org_uuid == org.id,
                OrganizationSourceLink.is_active.is_(True),
            )
        ).all()
    )
    if not links:
        return ProvenanceCheckOutcome(
            passed=False,
            provenance_score=0.0,
            active_links_count=0,
            raw_observations_count=0,
            approved_sources_count=0,
            banned_source_detected=False,
            effective_retention_days=default_retention_days,
            newest_collected_at=None,
            failed_rules=("RULE_CRITICAL_PROVENANCE_MISSING",),
            warnings=(),
        )

    obs_ids = [lnk.observation_id for lnk in links]
    raw_rows = list(
        session.scalars(select(RawObservation).where(RawObservation.id.in_(obs_ids))).all()
    )
    source_ids = list({lnk.source_id for lnk in links})
    sources = list(
        session.scalars(select(SourceDefinition).where(SourceDefinition.id.in_(source_ids))).all()
    )
    source_by_id = {src.id: src for src in sources}

    policies = list(
        session.scalars(
            select(SourcePolicy)
            .where(SourcePolicy.source_id.in_(source_ids))
            .order_by(SourcePolicy.created_at.desc())
        ).all()
    )
    latest_policy_by_src: dict[object, SourcePolicy] = {}
    for pol_row in policies:
        latest_policy_by_src.setdefault(pol_row.source_id, pol_row)

    banned_detected = False
    approved_count = 0
    retention_days = default_retention_days
    for lnk in links:
        src = source_by_id.get(lnk.source_id)
        try:
            assert_not_disallowed_source(
                source_key=lnk.source_key,
                base_url=src.base_url if src else None,
                connector_class=src.connector_class if src else lnk.source_channel,
            )
        except SourcePolicyError:
            banned_detected = True
        matched_pol = latest_policy_by_src.get(lnk.source_id)
        if src is not None and src.enabled and matched_pol is not None and matched_pol.approved:
            approved_count += 1
            retention_days = min(retention_days, max(1, int(matched_pol.retention_days)))

    failed_rules: list[str] = []
    warnings: list[str] = []
    if banned_detected:
        failed_rules.append("RULE_CRITICAL_BANNED_SOURCE")
    if not raw_rows:
        failed_rules.append("RULE_CRITICAL_PROVENANCE_MISSING")
    elif approved_count == 0:
        failed_rules.append("RULE_SOURCE_POLICY_UNAPPROVED")

    prov_count = len(
        list(
            session.scalars(
                select(FieldProvenance.id).where(
                    or_(
                        FieldProvenance.entity_id == str(org.id),
                        FieldProvenance.observation_id.in_(obs_ids),
                    )
                )
            ).all()
        )
    )
    if prov_count == 0:
        warnings.append("WARN_FIELD_PROVENANCE_SPARSE")

    newest_collected: datetime | None = None
    if raw_rows:
        newest_collected = max(r.collected_at for r in raw_rows if r.collected_at is not None)

    passed = bool(raw_rows) and approved_count > 0 and not banned_detected
    score = 0.0
    if raw_rows:
        score += 0.40
    if approved_count > 0 and not banned_detected:
        score += 0.40
    if len(links) >= 2:
        score += 0.20
    elif prov_count > 0:
        score += 0.15

    return ProvenanceCheckOutcome(
        passed=passed,
        provenance_score=round(min(1.0, score), 4),
        active_links_count=len(links),
        raw_observations_count=len(raw_rows),
        approved_sources_count=approved_count,
        banned_source_detected=banned_detected,
        effective_retention_days=retention_days,
        newest_collected_at=newest_collected,
        failed_rules=tuple(failed_rules),
        warnings=tuple(warnings),
    )
