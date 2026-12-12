"""Repository for Stage 7 search projections, tenant leads, and export jobs."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from sqlalchemy import func, or_, select

from packages.database.models.serving import (
    CompanySearchProjection,
    ContactSearchProjection,
    DataExportJob,
    LeadList,
    LeadListItem,
)
from packages.database.repositories.base import BaseRepository


class ServingProjectionRepository(BaseRepository[CompanySearchProjection]):
    """Manages PostgreSQL search projections, tenant-isolated leads, and export metadata."""

    model = CompanySearchProjection

    def upsert_company_projection(
        self,
        *,
        canonical_org_uuid: UUID,
        canonical_org_id: str,
        tenant_id: str | None,
        canonical_name: str,
        normalized_name: str,
        primary_domain: str | None,
        normalized_phone: str | None,
        country_code: str | None,
        state_code: str | None,
        city: str | None,
        postal_code: str | None,
        primary_industry: str | None,
        taxonomy_code: str | None,
        quality_score: float,
        approved_contacts_count: int,
        publication_version: str,
        search_document: str,
        profile_json: dict[str, Any],
    ) -> CompanySearchProjection:
        now = datetime.now(timezone.utc)
        existing = self.session.scalar(
            select(CompanySearchProjection).where(
                CompanySearchProjection.canonical_org_uuid == canonical_org_uuid
            )
        )
        dialect_name = self.session.bind.dialect.name if self.session.bind is not None else "sqlite"
        if existing is not None:
            existing.canonical_org_id = canonical_org_id
            existing.tenant_id = tenant_id
            existing.canonical_name = canonical_name
            existing.normalized_name = normalized_name
            existing.primary_domain = primary_domain
            existing.normalized_phone = normalized_phone
            existing.country_code = country_code
            existing.state_code = state_code
            existing.city = city
            existing.postal_code = postal_code
            existing.primary_industry = primary_industry
            existing.taxonomy_code = taxonomy_code
            existing.quality_score = quality_score
            existing.approved_contacts_count = approved_contacts_count
            existing.publication_version = publication_version
            existing.is_active = True
            existing.search_document = search_document
            existing.profile_json = dict(profile_json)
            existing.projected_at = now
            if dialect_name == "postgresql":
                existing.search_tsv = func.to_tsvector("simple", search_document)  # type: ignore[assignment]
            self.session.flush()
            return existing

        row = CompanySearchProjection(
            canonical_org_uuid=canonical_org_uuid,
            canonical_org_id=canonical_org_id,
            tenant_id=tenant_id,
            canonical_name=canonical_name,
            normalized_name=normalized_name,
            primary_domain=primary_domain,
            normalized_phone=normalized_phone,
            country_code=country_code,
            state_code=state_code,
            city=city,
            postal_code=postal_code,
            primary_industry=primary_industry,
            taxonomy_code=taxonomy_code,
            quality_score=quality_score,
            approved_contacts_count=approved_contacts_count,
            publication_version=publication_version,
            is_active=True,
            search_document=search_document,
            search_tsv=(
                func.to_tsvector("simple", search_document) if dialect_name == "postgresql" else None  # type: ignore[arg-type]
            ),
            profile_json=dict(profile_json),
            projected_at=now,
        )
        return self.add(row)

    def upsert_contact_projection(
        self,
        *,
        business_contact_id: UUID,
        canonical_org_uuid: UUID,
        canonical_org_id: str,
        tenant_id: str | None,
        company_name: str,
        contact_type: str,
        full_name: str | None,
        normalized_role: str | None,
        department: str | None,
        seniority_level: str | None,
        is_role_based: bool,
        contact_value: str,
        country_code: str | None,
        validation_status: str,
        confidence_score: float,
        is_suppressed: bool,
    ) -> ContactSearchProjection:
        existing = self.session.scalar(
            select(ContactSearchProjection).where(
                ContactSearchProjection.business_contact_id == business_contact_id
            )
        )
        if existing is not None:
            existing.canonical_org_uuid = canonical_org_uuid
            existing.canonical_org_id = canonical_org_id
            existing.tenant_id = tenant_id
            existing.company_name = company_name
            existing.contact_type = contact_type
            existing.full_name = full_name
            existing.normalized_role = normalized_role
            existing.department = department
            existing.seniority_level = seniority_level
            existing.is_role_based = is_role_based
            existing.contact_value = contact_value
            existing.country_code = country_code
            existing.validation_status = validation_status
            existing.confidence_score = confidence_score
            existing.is_suppressed = is_suppressed
            self.session.flush()
            return existing

        row = ContactSearchProjection(
            business_contact_id=business_contact_id,
            canonical_org_uuid=canonical_org_uuid,
            canonical_org_id=canonical_org_id,
            tenant_id=tenant_id,
            company_name=company_name,
            contact_type=contact_type,
            full_name=full_name,
            normalized_role=normalized_role,
            department=department,
            seniority_level=seniority_level,
            is_role_based=is_role_based,
            contact_value=contact_value,
            country_code=country_code,
            validation_status=validation_status,
            confidence_score=confidence_score,
            is_suppressed=is_suppressed,
        )
        self.session.add(row)
        self.session.flush()
        return row

    def get_visible_company_by_id(
        self,
        canonical_org_id: str,
        *,
        tenant_id: str,
    ) -> CompanySearchProjection | None:
        stmt = select(CompanySearchProjection).where(
            CompanySearchProjection.canonical_org_id == canonical_org_id,
            CompanySearchProjection.is_active.is_(True),
            or_(
                CompanySearchProjection.tenant_id.is_(None),
                CompanySearchProjection.tenant_id == tenant_id,
            ),
        )
        return self.session.scalar(stmt)

    def create_lead_list(
        self,
        *,
        tenant_id: str,
        name: str,
        description: str | None = None,
        created_by: str = "customer",
    ) -> LeadList:
        existing = self.session.scalar(
            select(LeadList).where(LeadList.tenant_id == tenant_id, LeadList.name == name)
        )
        if existing is not None:
            return existing
        row = LeadList(
            tenant_id=tenant_id,
            name=name,
            description=description,
            created_by=created_by,
        )
        self.session.add(row)
        self.session.flush()
        return row

    def list_lead_lists_for_tenant(self, tenant_id: str) -> list[LeadList]:
        stmt = (
            select(LeadList)
            .where(LeadList.tenant_id == tenant_id)
            .order_by(LeadList.created_at.desc())
        )
        return list(self.session.scalars(stmt).all())

    def get_lead_list_for_tenant(self, list_id: UUID, *, tenant_id: str) -> LeadList | None:
        stmt = select(LeadList).where(LeadList.id == list_id, LeadList.tenant_id == tenant_id)
        return self.session.scalar(stmt)

    def add_lead_item(
        self,
        *,
        lead_list_id: UUID,
        tenant_id: str,
        canonical_org_id: str,
        company_name: str,
        lead_status: str = "new",
        notes: str | None = None,
    ) -> LeadListItem:
        existing = self.session.scalar(
            select(LeadListItem).where(
                LeadListItem.lead_list_id == lead_list_id,
                LeadListItem.canonical_org_id == canonical_org_id,
            )
        )
        if existing is not None:
            existing.lead_status = lead_status
            if notes is not None:
                existing.notes = notes
            self.session.flush()
            return existing

        row = LeadListItem(
            lead_list_id=lead_list_id,
            tenant_id=tenant_id,
            canonical_org_id=canonical_org_id,
            company_name=company_name,
            lead_status=lead_status,
            notes=notes,
        )
        self.session.add(row)
        self.session.flush()
        return row

    def list_lead_items(self, lead_list_id: UUID, *, tenant_id: str) -> list[LeadListItem]:
        stmt = (
            select(LeadListItem)
            .where(LeadListItem.lead_list_id == lead_list_id, LeadListItem.tenant_id == tenant_id)
            .order_by(LeadListItem.created_at.asc())
        )
        return list(self.session.scalars(stmt).all())

    def create_export_job(
        self,
        *,
        tenant_id: str,
        export_format: str,
        row_count: int,
        file_path: str,
        sha256: str,
        filter_json: dict[str, Any],
    ) -> DataExportJob:
        row = DataExportJob(
            tenant_id=tenant_id,
            export_format=export_format,
            status="completed",
            row_count=row_count,
            file_path=file_path,
            sha256=sha256,
            filter_json=dict(filter_json),
        )
        self.session.add(row)
        self.session.flush()
        return row

    def get_export_for_tenant(self, export_id: UUID, *, tenant_id: str) -> DataExportJob | None:
        stmt = select(DataExportJob).where(
            DataExportJob.id == export_id,
            DataExportJob.tenant_id == tenant_id,
        )
        return self.session.scalar(stmt)
