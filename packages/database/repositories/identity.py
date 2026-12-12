"""Repository for Stage 3 canonical organizations, source links, and merge/unmerge history."""

from __future__ import annotations

import uuid
from typing import Any
from uuid import UUID

from sqlalchemy import func, select

from packages.core.exceptions import ValidationError
from packages.database.models.enrichment import EnrichedCompanyObservation
from packages.database.models.identity import (
    CanonicalOrganization,
    EntityMergeHistory,
    OrganizationSourceLink,
)
from packages.database.models.raw_observation import RawObservation
from packages.database.repositories.base import BaseRepository


class IdentityResolutionRepository(BaseRepository[CanonicalOrganization]):
    """Manages canonical organizations, preserved source evidence links, merges, and unmerges."""

    model = CanonicalOrganization

    def get_by_canonical_org_id(self, canonical_org_id: str) -> CanonicalOrganization | None:
        stmt = select(CanonicalOrganization).where(
            CanonicalOrganization.canonical_org_id == canonical_org_id
        )
        return self.session.scalar(stmt)

    def get_link_by_observation(self, observation_id: UUID) -> OrganizationSourceLink | None:
        stmt = select(OrganizationSourceLink).where(
            OrganizationSourceLink.observation_id == observation_id
        )
        return self.session.scalar(stmt)

    def list_links_for_org(self, canonical_org_uuid: UUID) -> list[OrganizationSourceLink]:
        stmt = (
            select(OrganizationSourceLink)
            .where(
                OrganizationSourceLink.canonical_org_uuid == canonical_org_uuid,
                OrganizationSourceLink.is_active.is_(True),
            )
            .order_by(OrganizationSourceLink.created_at.asc())
        )
        return list(self.session.scalars(stmt).all())

    def list_merge_history(self, org_uuid: UUID) -> list[EntityMergeHistory]:
        stmt = (
            select(EntityMergeHistory)
            .where(
                (EntityMergeHistory.target_org_uuid == org_uuid)
                | (EntityMergeHistory.source_org_uuid == org_uuid)
            )
            .order_by(EntityMergeHistory.occurred_at.asc())
        )
        return list(self.session.scalars(stmt).all())

    def create_canonical_org(
        self,
        *,
        canonical_org_id: str,
        canonical_name: str,
        normalized_name: str,
        primary_domain: str | None = None,
        normalized_phone: str | None = None,
        country_code: str | None = None,
        state_code: str | None = None,
        city: str | None = None,
        postal_code: str | None = None,
        normalized_address: str | None = None,
        primary_industry: str | None = None,
        taxonomy_code: str | None = None,
        source_count: int = 1,
        confidence_score: float = 0.0,
        resolution_version: str = "3.0.0",
        attributes_json: dict[str, Any] | None = None,
    ) -> CanonicalOrganization:
        existing = self.get_by_canonical_org_id(canonical_org_id)
        if existing is not None:
            existing.canonical_name = canonical_name
            existing.normalized_name = normalized_name
            existing.primary_domain = primary_domain
            existing.normalized_phone = normalized_phone
            existing.country_code = country_code
            existing.state_code = state_code
            existing.city = city
            existing.postal_code = postal_code
            existing.normalized_address = normalized_address
            existing.primary_industry = primary_industry
            existing.taxonomy_code = taxonomy_code
            existing.source_count = source_count
            existing.confidence_score = confidence_score
            existing.resolution_version = resolution_version
            existing.status = "active"
            existing.merged_into_org_id = None
            existing.attributes_json = dict(attributes_json or {})
            self.session.flush()
            return existing

        org = CanonicalOrganization(
            canonical_org_id=canonical_org_id,
            canonical_name=canonical_name,
            normalized_name=normalized_name,
            primary_domain=primary_domain,
            normalized_phone=normalized_phone,
            country_code=country_code,
            state_code=state_code,
            city=city,
            postal_code=postal_code,
            normalized_address=normalized_address,
            primary_industry=primary_industry,
            taxonomy_code=taxonomy_code,
            status="active",
            source_count=source_count,
            confidence_score=confidence_score,
            resolution_version=resolution_version,
            attributes_json=dict(attributes_json or {}),
        )
        return self.add(org)

    def link_observation(
        self,
        *,
        canonical_org_uuid: UUID,
        observation_id: UUID,
        enriched_observation_id: UUID | None,
        source_id: UUID,
        source_key: str,
        source_channel: str,
        external_record_id: str,
        match_score: float,
        match_method: str,
        reason: str = "stage3_resolution",
        evidence_json: dict[str, Any] | None = None,
        actor: str = "stage_3_identity",
    ) -> OrganizationSourceLink:
        existing = self.get_link_by_observation(observation_id)
        if existing is not None:
            prev_org = existing.canonical_org_uuid
            existing.canonical_org_uuid = canonical_org_uuid
            existing.enriched_observation_id = enriched_observation_id
            existing.match_score = match_score
            existing.match_method = match_method
            existing.is_active = True
            self.session.flush()
            if prev_org != canonical_org_uuid:
                self._refresh_source_count(prev_org)
                self._refresh_source_count(canonical_org_uuid)
                self.record_history(
                    operation="merge",
                    target_org_uuid=canonical_org_uuid,
                    source_org_uuid=prev_org,
                    observation_id=observation_id,
                    source_key=source_key,
                    external_record_id=external_record_id,
                    match_score=match_score,
                    reason=reason,
                    actor=actor,
                    evidence_json=evidence_json,
                )
            return existing

        link = OrganizationSourceLink(
            canonical_org_uuid=canonical_org_uuid,
            observation_id=observation_id,
            enriched_observation_id=enriched_observation_id,
            source_id=source_id,
            source_key=source_key,
            source_channel=source_channel,
            external_record_id=external_record_id,
            match_score=match_score,
            match_method=match_method,
            is_active=True,
        )
        self.session.add(link)
        self.session.flush()
        self._refresh_source_count(canonical_org_uuid)
        self.record_history(
            operation="link",
            target_org_uuid=canonical_org_uuid,
            observation_id=observation_id,
            source_key=source_key,
            external_record_id=external_record_id,
            match_score=match_score,
            reason=reason,
            actor=actor,
            evidence_json=evidence_json,
        )
        return link

    def merge_organizations(
        self,
        *,
        source_org_uuid: UUID,
        target_org_uuid: UUID,
        reason: str,
        match_score: float = 1.0,
        evidence_json: dict[str, Any] | None = None,
        actor: str = "stage_3_identity",
    ) -> CanonicalOrganization:
        """Merge source canonical cluster into target while preserving all source links & history."""
        if source_org_uuid == target_org_uuid:
            raise ValidationError("Cannot merge a canonical organization into itself")

        source_org = self.get(source_org_uuid)
        target_org = self.get(target_org_uuid)
        if source_org is None or target_org is None:
            raise ValidationError("Both source and target canonical organizations must exist")

        links = self.list_links_for_org(source_org_uuid)
        moved_obs_ids = [str(lnk.observation_id) for lnk in links]
        for link in links:
            link.canonical_org_uuid = target_org_uuid
            link.match_score = match_score
            link.match_method = "manual_merge"
        source_org.status = "merged"
        source_org.merged_into_org_id = target_org_uuid
        source_org.source_count = 0
        self.session.flush()
        self._refresh_source_count(target_org_uuid)

        self.record_history(
            operation="merge",
            target_org_uuid=target_org_uuid,
            source_org_uuid=source_org_uuid,
            match_score=match_score,
            reason=reason,
            actor=actor,
            evidence_json={**(evidence_json or {}), "moved_observation_ids": moved_obs_ids},
        )
        return target_org

    def unmerge_observation(
        self,
        *,
        observation_id: UUID,
        reason: str,
        actor: str = "stage_3_identity",
    ) -> tuple[CanonicalOrganization, CanonicalOrganization]:
        """Split a source observation out into a standalone canonical organization cleanly."""
        link = self.get_link_by_observation(observation_id)
        if link is None:
            raise ValidationError(f"No canonical link found for observation_id={observation_id}")

        old_org = self.get(link.canonical_org_uuid)
        if old_org is None:
            raise ValidationError("Linked canonical organization does not exist")

        sibling_links = self.list_links_for_org(old_org.id)
        if len(sibling_links) <= 1:
            raise ValidationError(
                f"Observation {observation_id} is the sole member of {old_org.canonical_org_id}; cannot unmerge a singleton"
            )

        raw_obs = self.session.scalar(
            select(RawObservation).where(RawObservation.id == observation_id)
        )
        if raw_obs is None:
            raise ValidationError(f"Original RawObservation {observation_id} missing")

        enr_obs = None
        if link.enriched_observation_id is not None:
            enr_obs = self.session.scalar(
                select(EnrichedCompanyObservation).where(
                    EnrichedCompanyObservation.id == link.enriched_observation_id
                )
            )

        extracted = raw_obs.payload_json.get("extracted") or {}
        raw_part = raw_obs.payload_json.get("raw") or {}
        display_name = (
            (enr_obs.company_name if enr_obs and enr_obs.company_name else None)
            or extracted.get("business_name")
            or raw_part.get("business_name")
            or raw_part.get("Nombre")
            or old_org.canonical_name
        )

        new_org_code = f"org_split_{uuid.uuid4().hex[:14]}"
        new_org = CanonicalOrganization(
            canonical_org_id=new_org_code,
            canonical_name=str(display_name),
            normalized_name=str(display_name).lower(),
            primary_domain=enr_obs.canonical_domain if enr_obs else None,
            normalized_phone=old_org.normalized_phone,
            country_code=raw_obs.country_code,
            state_code=raw_obs.state_code,
            city=str(extracted.get("city")) if extracted.get("city") else None,
            postal_code=str(extracted.get("postal_code")) if extracted.get("postal_code") else None,
            normalized_address=str(extracted.get("address")) if extracted.get("address") else None,
            primary_industry=enr_obs.primary_industry if enr_obs else None,
            taxonomy_code=enr_obs.taxonomy_code if enr_obs else None,
            status="active",
            source_count=1,
            confidence_score=enr_obs.overall_confidence if enr_obs else 0.7,
            resolution_version=old_org.resolution_version,
            attributes_json={
                "split_from": old_org.canonical_org_id,
                "source_key": link.source_key,
            },
        )
        self.session.add(new_org)
        self.session.flush()

        link.canonical_org_uuid = new_org.id
        link.match_score = 1.0
        link.match_method = "manual_unmerge"
        self.session.flush()
        self._refresh_source_count(old_org.id)

        self.record_history(
            operation="unmerge",
            target_org_uuid=new_org.id,
            source_org_uuid=old_org.id,
            observation_id=observation_id,
            source_key=link.source_key,
            external_record_id=link.external_record_id,
            match_score=1.0,
            reason=reason,
            actor=actor,
            evidence_json={
                "previous_canonical_org_id": old_org.canonical_org_id,
                "new_canonical_org_id": new_org.canonical_org_id,
            },
        )
        return old_org, new_org

    def record_history(
        self,
        *,
        operation: str,
        target_org_uuid: UUID,
        source_org_uuid: UUID | None = None,
        observation_id: UUID | None = None,
        source_key: str | None = None,
        external_record_id: str | None = None,
        match_score: float | None = None,
        reason: str = "",
        actor: str = "stage_3_identity",
        evidence_json: dict[str, Any] | None = None,
    ) -> EntityMergeHistory:
        event = EntityMergeHistory(
            operation=operation,
            target_org_uuid=target_org_uuid,
            source_org_uuid=source_org_uuid,
            observation_id=observation_id,
            source_key=source_key,
            external_record_id=external_record_id,
            match_score=match_score,
            reason=reason,
            actor=actor,
            evidence_json=dict(evidence_json or {}),
        )
        self.session.add(event)
        self.session.flush()
        return event

    def _refresh_source_count(self, org_uuid: UUID) -> None:
        count = int(
            self.session.scalar(
                select(func.count())
                .select_from(OrganizationSourceLink)
                .where(
                    OrganizationSourceLink.canonical_org_uuid == org_uuid,
                    OrganizationSourceLink.is_active.is_(True),
                )
            )
            or 0
        )
        org = self.get(org_uuid)
        if org is not None:
            org.source_count = count
            self.session.flush()
