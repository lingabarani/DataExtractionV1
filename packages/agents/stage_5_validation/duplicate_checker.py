"""Stage 5 pre-publication active duplicate detection across canonical entities."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from sqlalchemy import and_, or_, select
from sqlalchemy.orm import Session

from packages.database.models import CanonicalOrganization


@dataclass(frozen=True)
class DuplicateCheckOutcome:
    """Summary of active duplicate sibling checks for one canonical organization."""

    passed: bool
    conflicts: tuple[dict[str, Any], ...]
    failed_rules: tuple[str, ...]


def check_organization_duplicates(
    session: Session,
    org: CanonicalOrganization,
) -> DuplicateCheckOutcome:
    """Detect unresolved active CanonicalOrganization collisions by domain, phone, or name+state."""
    clauses = []
    if org.primary_domain:
        clauses.append(CanonicalOrganization.primary_domain == org.primary_domain)
    if org.normalized_name and org.country_code and org.state_code:
        clauses.append(
            and_(
                CanonicalOrganization.normalized_name == org.normalized_name,
                CanonicalOrganization.country_code == org.country_code,
                CanonicalOrganization.state_code == org.state_code,
            )
        )
    if org.normalized_name and org.normalized_phone:
        clauses.append(
            and_(
                CanonicalOrganization.normalized_name == org.normalized_name,
                CanonicalOrganization.normalized_phone == org.normalized_phone,
            )
        )

    if not clauses:
        return DuplicateCheckOutcome(passed=True, conflicts=(), failed_rules=())

    siblings = list(
        session.scalars(
            select(CanonicalOrganization).where(
                CanonicalOrganization.id != org.id,
                CanonicalOrganization.status == "active",
                or_(*clauses),
            )
        ).all()
    )

    conflicts: list[dict[str, Any]] = []
    for sib in siblings:
        match_reasons: list[str] = []
        if org.primary_domain and sib.primary_domain == org.primary_domain:
            match_reasons.append("primary_domain")
        if (
            org.normalized_name
            and sib.normalized_name == org.normalized_name
            and org.country_code == sib.country_code
            and org.state_code == sib.state_code
        ):
            match_reasons.append("normalized_name_state")
        if (
            org.normalized_name
            and org.normalized_phone
            and sib.normalized_name == org.normalized_name
            and sib.normalized_phone == org.normalized_phone
        ):
            match_reasons.append("normalized_name_phone")
        conflicts.append(
            {
                "conflicting_org_uuid": str(sib.id),
                "conflicting_canonical_org_id": sib.canonical_org_id,
                "match_reasons": match_reasons,
            }
        )

    if conflicts:
        return DuplicateCheckOutcome(
            passed=False,
            conflicts=tuple(conflicts),
            failed_rules=("RULE_DUPLICATE_ACTIVE_CONFLICT",),
        )
    return DuplicateCheckOutcome(passed=True, conflicts=(), failed_rules=())
