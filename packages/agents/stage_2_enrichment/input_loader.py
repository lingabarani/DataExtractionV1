"""Stage 2 Phase 1 organization input loader consuming Stage 1 Google Maps records."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from typing import Literal

from sqlalchemy import exists, or_, select
from sqlalchemy.orm import Session

from packages.agents.stage_2_enrichment.schemas import Stage2OrganizationInput
from packages.agents.stage_2_enrichment.website_discovery import (
    extract_registered_domain,
    is_third_party_domain,
    normalize_candidate_url,
)
from packages.core.exceptions import SSRFSecurityError
from packages.database.models.enrichment import EnrichedCompanyObservation
from packages.database.models.google_maps import GoogleMapsDiscoveredBusiness


def _extract_verified_domain(website: str | None) -> str | None:
    if not website or not website.strip():
        return None
    try:
        normalized = normalize_candidate_url(website)
    except (SSRFSecurityError, ValueError):
        return None
    domain = extract_registered_domain(normalized)
    if not domain or "." not in domain or is_third_party_domain(domain):
        return None
    return domain


class Stage2OrganizationInputLoader:
    """Loads Stage 1 organizations in batches with filtering and completion skipping."""

    def __init__(
        self,
        session: Session,
        *,
        extraction_version: str = "2.0.0",
    ) -> None:
        self._session = session
        self._extraction_version = extraction_version

    def _build_query(
        self,
        *,
        country_codes: Sequence[str] | None = None,
        state_codes: Sequence[str] | None = None,
        category_filters: Sequence[str] | None = None,
        processing_status: Literal["pending", "completed", "all"] = "pending",
        detail_statuses: Sequence[str] | None = None,
        skip_completed: bool = True,
    ):
        already_enriched = exists().where(
            EnrichedCompanyObservation.extraction_version == self._extraction_version,
            or_(
                EnrichedCompanyObservation.organization_id == GoogleMapsDiscoveredBusiness.id,
                (
                    EnrichedCompanyObservation.organization_id.is_(None)
                    & (EnrichedCompanyObservation.observation_id == GoogleMapsDiscoveredBusiness.raw_observation_id)
                ),
            ),
        )

        stmt = select(GoogleMapsDiscoveredBusiness)

        if country_codes:
            norm_countries = [c.strip().upper() for c in country_codes if c.strip()]
            if norm_countries:
                stmt = stmt.where(GoogleMapsDiscoveredBusiness.country_code.in_(norm_countries))

        if state_codes:
            norm_states = [s.strip().upper() for s in state_codes if s.strip()]
            if norm_states:
                stmt = stmt.where(GoogleMapsDiscoveredBusiness.state_code.in_(norm_states))

        if category_filters:
            cats = [c.strip() for c in category_filters if c.strip()]
            if cats:
                stmt = stmt.where(
                    or_(
                        GoogleMapsDiscoveredBusiness.category_id.in_(cats),
                        GoogleMapsDiscoveredBusiness.category_name.in_(cats),
                        GoogleMapsDiscoveredBusiness.primary_category.in_(cats),
                    )
                )

        if detail_statuses:
            stmt = stmt.where(
                GoogleMapsDiscoveredBusiness.detail_extraction_status.in_(list(detail_statuses))
            )

        effective_status = processing_status
        if skip_completed and effective_status == "all":
            effective_status = "pending"

        if effective_status == "pending":
            stmt = stmt.where(~already_enriched)
        elif effective_status == "completed":
            stmt = stmt.where(already_enriched)

        return stmt.order_by(
            GoogleMapsDiscoveredBusiness.country_code.asc(),
            GoogleMapsDiscoveredBusiness.state_code.asc(),
            GoogleMapsDiscoveredBusiness.collected_at.asc(),
            GoogleMapsDiscoveredBusiness.id.asc(),
        )

    def load_batch(
        self,
        *,
        batch_size: int = 50,
        offset: int = 0,
        country_codes: Sequence[str] | None = None,
        state_codes: Sequence[str] | None = None,
        category_filters: Sequence[str] | None = None,
        processing_status: Literal["pending", "completed", "all"] = "pending",
        detail_statuses: Sequence[str] | None = None,
        skip_completed: bool = True,
    ) -> list[Stage2OrganizationInput]:
        """Load one filtered batch of Stage 1 organizations preserving organization IDs."""
        limit = max(1, int(batch_size))
        off = max(0, int(offset))
        stmt = (
            self._build_query(
                country_codes=country_codes,
                state_codes=state_codes,
                category_filters=category_filters,
                processing_status=processing_status,
                detail_statuses=detail_statuses,
                skip_completed=skip_completed,
            )
            .offset(off)
            .limit(limit)
        )
        rows = list(self._session.scalars(stmt).all())
        return [self._to_input_model(row, status_label=processing_status) for row in rows]

    def iter_batches(
        self,
        *,
        batch_size: int = 50,
        max_records: int | None = None,
        country_codes: Sequence[str] | None = None,
        state_codes: Sequence[str] | None = None,
        category_filters: Sequence[str] | None = None,
        processing_status: Literal["pending", "completed", "all"] = "pending",
        detail_statuses: Sequence[str] | None = None,
        skip_completed: bool = True,
    ) -> Iterator[list[Stage2OrganizationInput]]:
        """Yield consecutive batches of organizations until exhausted or max_records reached."""
        offset = 0
        yielded = 0
        while True:
            step = batch_size
            if max_records is not None:
                remaining = max_records - yielded
                if remaining <= 0:
                    break
                step = min(batch_size, remaining)
            batch = self.load_batch(
                batch_size=step,
                offset=offset,
                country_codes=country_codes,
                state_codes=state_codes,
                category_filters=category_filters,
                processing_status=processing_status,
                detail_statuses=detail_statuses,
                skip_completed=skip_completed,
            )
            if not batch:
                break
            yield batch
            yielded += len(batch)
            offset += len(batch)
            if len(batch) < step:
                break

    @staticmethod
    def _to_input_model(
        row: GoogleMapsDiscoveredBusiness,
        *,
        status_label: str = "pending",
    ) -> Stage2OrganizationInput:
        category = (
            (row.primary_category or "").strip()
            or (row.category_name or "").strip()
            or None
        )
        phone = (row.international_phone or "").strip() or (row.phone or "").strip() or None
        website = (row.website or "").strip() or None
        return Stage2OrganizationInput(
            organization_id=row.id,
            raw_observation_id=row.raw_observation_id,
            company_name=row.business_name.strip(),
            country=row.country_code.strip().upper(),
            state=row.state_code.strip().upper() if row.state_code else None,
            state_name=row.state_name.strip() if row.state_name else None,
            city=row.city.strip() if row.city else None,
            business_category=category,
            category_id=row.category_id,
            phone=phone,
            website=website,
            verified_domain=_extract_verified_domain(website),
            processing_status=status_label,
        )
