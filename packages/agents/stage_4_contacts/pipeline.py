"""End-to-end Stage 4 Contact Intelligence and Verification service."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import UUID

from sqlalchemy import or_, select
from sqlalchemy.orm import Session

from packages.agents.stage_4_contacts.privacy import (
    PrivacyPolicyEngine,
    hash_contact_value,
    redact_contact_preview,
)
from packages.agents.stage_4_contacts.role_classifier import classify_role
from packages.agents.stage_4_contacts.scoring import (
    score_email_contact,
    score_leadership_contact,
    score_phone_contact,
)
from packages.agents.stage_4_contacts.validators import (
    MXResolverFn,
    validate_business_email,
    validate_business_phone,
)
from packages.core.config import REPO_ROOT
from packages.core.logging import get_logger
from packages.database.models import (
    CanonicalOrganization,
    EnrichedCompanyObservation,
    OrganizationSourceLink,
    RawObservation,
)
from packages.database.repositories import (
    AuditProvenanceRepository,
    ContactIntelligenceRepository,
)

STAGE4_CONTACT_VERSION = "4.0.0"

_logger = get_logger("packages.agents.stage_4_contacts.pipeline")


@dataclass(frozen=True)
class Stage4ContactSummary:
    """Summary metrics emitted by a Stage 4 contact intelligence run."""

    run_id: str
    extraction_version: str
    organizations_evaluated: int
    contacts_persisted: int
    verified_contacts_count: int
    suppressed_blocked_count: int
    privacy_rejected_count: int
    invalid_rejected_count: int
    artifact_uri: str | None


@dataclass(frozen=True)
class _CandidateContact:
    contact_type: str  # "email" | "phone" | "leadership"
    raw_value: str
    full_name: str | None = None
    raw_role_title: str | None = None
    source_url: str | None = None
    source_key: str | None = None
    source_observation_id: UUID | None = None
    enriched_observation_id: UUID | None = None
    website_verified: bool = False
    is_public_disclosure: bool = True
    flagged_personal_private: bool = False


class Stage4ContactService:
    """Extracts, associates, validates, scores, and privacy-screens corporate contacts."""

    def __init__(
        self,
        *,
        privacy_engine: PrivacyPolicyEngine | None = None,
        mx_resolver: MXResolverFn | None = None,
        check_mx: bool = True,
        staging_root: Path | None = None,
        extraction_version: str = STAGE4_CONTACT_VERSION,
    ) -> None:
        self._privacy = privacy_engine or PrivacyPolicyEngine()
        self._mx_resolver = mx_resolver
        self._check_mx = check_mx
        base_staging = (staging_root or (REPO_ROOT / "data" / "staging")).resolve()
        self._contacts_dir = (base_staging / "contacts").resolve()
        self._contacts_dir.mkdir(parents=True, exist_ok=True)
        self.extraction_version = extraction_version

    def _gather_candidates_for_org(
        self,
        session: Session,
        org: CanonicalOrganization,
    ) -> list[_CandidateContact]:
        links = list(
            session.scalars(
                select(OrganizationSourceLink).where(
                    OrganizationSourceLink.canonical_org_uuid == org.id,
                    OrganizationSourceLink.is_active.is_(True),
                )
            ).all()
        )
        obs_ids = [link.observation_id for link in links]
        enr_ids = [link.enriched_observation_id for link in links if link.enriched_observation_id]

        raw_by_id: dict[UUID, RawObservation] = {}
        if obs_ids:
            for raw_row in session.scalars(
                select(RawObservation).where(RawObservation.id.in_(obs_ids))
            ).all():
                raw_by_id[raw_row.id] = raw_row

        enr_by_obs: dict[UUID, EnrichedCompanyObservation] = {}
        enr_rows: list[EnrichedCompanyObservation] = []
        if enr_ids and obs_ids:
            enr_rows = list(
                session.scalars(
                    select(EnrichedCompanyObservation).where(
                        or_(
                            EnrichedCompanyObservation.id.in_(enr_ids),
                            EnrichedCompanyObservation.observation_id.in_(obs_ids),
                        )
                    )
                ).all()
            )
        elif obs_ids:
            enr_rows = list(
                session.scalars(
                    select(EnrichedCompanyObservation).where(
                        EnrichedCompanyObservation.observation_id.in_(obs_ids)
                    )
                ).all()
            )
        for enr_row in enr_rows:
            enr_by_obs.setdefault(enr_row.observation_id, enr_row)

        candidates: list[_CandidateContact] = []

        for link in links:
            obs = raw_by_id.get(link.observation_id)
            enr = enr_by_obs.get(link.observation_id)
            if enr is not None:
                for cue in enr.business_contacts_json or []:
                    ctype = str(cue.get("contact_type", "")).strip().lower()
                    val = str(cue.get("value", "")).strip()
                    if ctype not in {"email", "phone"} or not val:
                        continue
                    candidates.append(
                        _CandidateContact(
                            contact_type=ctype,
                            raw_value=val,
                            full_name=cue.get("full_name"),
                            raw_role_title=cue.get("label") or cue.get("role_title"),
                            source_url=cue.get("source_url") or enr.website_url,
                            source_key=enr.source_key,
                            source_observation_id=link.observation_id,
                            enriched_observation_id=enr.id,
                            website_verified=enr.website_verified,
                            is_public_disclosure=bool(cue.get("is_public_disclosure", True)),
                            flagged_personal_private=bool(cue.get("personal_private", False)),
                        )
                    )

                for lead in enr.leadership_cues_json or []:
                    name = str(lead.get("name", "")).strip()
                    role_title = str(lead.get("role_title", "")).strip()
                    if not name:
                        continue
                    candidates.append(
                        _CandidateContact(
                            contact_type="leadership",
                            raw_value=f"{name}|{role_title}",
                            full_name=name,
                            raw_role_title=role_title or None,
                            source_url=lead.get("source_url") or enr.website_url,
                            source_key=enr.source_key,
                            source_observation_id=link.observation_id,
                            enriched_observation_id=enr.id,
                            website_verified=enr.website_verified,
                            is_public_disclosure=True,
                        )
                    )

            if obs is not None and isinstance(obs.payload_json, dict):
                extracted = obs.payload_json.get("extracted")
                if not isinstance(extracted, dict):
                    extracted = obs.payload_json
                phone_val = extracted.get("phone")
                if isinstance(phone_val, str) and phone_val.strip():
                    candidates.append(
                        _CandidateContact(
                            contact_type="phone",
                            raw_value=phone_val.strip(),
                            raw_role_title="Listed Business Phone",
                            source_url=extracted.get("listing_url") or extracted.get("website"),
                            source_key=obs.source_key,
                            source_observation_id=obs.id,
                            enriched_observation_id=enr.id if enr else None,
                            website_verified=bool(enr and enr.website_verified),
                            is_public_disclosure=True,
                        )
                    )
                email_val = extracted.get("email")
                if isinstance(email_val, str) and email_val.strip():
                    candidates.append(
                        _CandidateContact(
                            contact_type="email",
                            raw_value=email_val.strip(),
                            raw_role_title=extracted.get("contact_role") or "Published Inquiry",
                            source_url=extracted.get("listing_url") or extracted.get("website"),
                            source_key=obs.source_key,
                            source_observation_id=obs.id,
                            enriched_observation_id=enr.id if enr else None,
                            website_verified=bool(enr and enr.website_verified),
                            is_public_disclosure=True,
                        )
                    )

        if org.normalized_phone:
            candidates.append(
                _CandidateContact(
                    contact_type="phone",
                    raw_value=org.normalized_phone,
                    raw_role_title="Canonical Organization Line",
                    source_key="stage_3_canonical",
                    source_observation_id=links[0].observation_id if links else None,
                    enriched_observation_id=links[0].enriched_observation_id if links else None,
                    website_verified=True,
                    is_public_disclosure=True,
                )
            )
        return candidates

    def process_organizations(
        self,
        session: Session,
        *,
        run_id: str,
        canonical_org_uuids: list[UUID] | None = None,
        limit: int = 250,
    ) -> Stage4ContactSummary:
        """Process active canonical organizations into verified, privacy-screened contacts."""
        stmt = (
            select(CanonicalOrganization)
            .where(CanonicalOrganization.status == "active")
            .order_by(CanonicalOrganization.created_at.asc())
            .limit(limit)
        )
        if canonical_org_uuids is not None:
            if not canonical_org_uuids:
                return Stage4ContactSummary(
                    run_id=run_id,
                    extraction_version=self.extraction_version,
                    organizations_evaluated=0,
                    contacts_persisted=0,
                    verified_contacts_count=0,
                    suppressed_blocked_count=0,
                    privacy_rejected_count=0,
                    invalid_rejected_count=0,
                    artifact_uri=None,
                )
            stmt = select(CanonicalOrganization).where(
                CanonicalOrganization.id.in_(canonical_org_uuids),
                CanonicalOrganization.status == "active",
            )

        orgs = list(session.scalars(stmt).all())
        contacts_repo = ContactIntelligenceRepository(session)
        audit_repo = AuditProvenanceRepository(session)

        contacts_persisted = 0
        verified_count = 0
        suppressed_blocked = 0
        privacy_rejected = 0
        invalid_rejected = 0
        artifact_rows: list[dict[str, Any]] = []

        for org in orgs:
            candidates = self._gather_candidates_for_org(session, org)
            seen_keys: set[tuple[str, str]] = set()

            for cand in candidates:
                if cand.contact_type == "email":
                    email_res = validate_business_email(
                        cand.raw_value,
                        org_domain=org.primary_domain,
                        check_mx=self._check_mx,
                        mx_resolver=self._mx_resolver,
                    )
                    if not email_res.syntax_valid or not email_res.normalized_email or email_res.validation_status == "invalid":
                        invalid_rejected += 1
                        continue

                    dedupe_key = ("email", email_res.normalized_email)
                    if dedupe_key in seen_keys:
                        continue
                    seen_keys.add(dedupe_key)

                    role = classify_role(
                        cand.raw_role_title,
                        email_local_part=email_res.local_part,
                        contact_type="email",
                    )
                    privacy = self._privacy.evaluate_contact_privacy(
                        session,
                        contact_type="email",
                        normalized_value=email_res.normalized_email,
                        email_domain=email_res.domain,
                        domain_matches_org=email_res.domain_matches_org,
                        is_free_webmail=email_res.is_free_webmail,
                        role_classification=role,
                        is_public_disclosure=cand.is_public_disclosure,
                        flagged_personal_private=cand.flagged_personal_private,
                    )
                    if not privacy.allowed:
                        if privacy.status == "suppressed":
                            suppressed_blocked += 1
                        else:
                            privacy_rejected += 1
                        audit_repo.record_event(
                            actor="stage_4_contacts",
                            action=f"contact_{privacy.status}_blocked",
                            resource_type="business_contact",
                            resource_id=redact_contact_preview(email_res.normalized_email),
                            correlation_id=run_id,
                            metadata_json={
                                "canonical_org_id": org.canonical_org_id,
                                "contact_type": "email",
                                "reason": privacy.reason,
                                "value_sha256": privacy.value_sha256,
                            },
                        )
                        continue

                    confidence = score_email_contact(
                        email_res,
                        role,
                        source_corroborated=cand.website_verified,
                    )
                    contact_row = contacts_repo.upsert_contact(
                        canonical_org_uuid=org.id,
                        contact_type="email",
                        normalized_value=email_res.normalized_email,
                        value_sha256=privacy.value_sha256,
                        raw_value=cand.raw_value,
                        source_observation_id=cand.source_observation_id,
                        enriched_observation_id=cand.enriched_observation_id,
                        full_name=cand.full_name,
                        raw_role_title=cand.raw_role_title,
                        normalized_role=role.normalized_role,
                        department=role.department,
                        seniority_level=role.seniority_level,
                        is_role_based_contact=role.is_role_based,
                        email_domain=email_res.domain,
                        domain_matches_org=email_res.domain_matches_org,
                        syntax_valid=email_res.syntax_valid,
                        mx_valid=email_res.mx_valid,
                        validation_status=email_res.validation_status,
                        validation_method="email_validator+dns_mx" if self._check_mx else "email_validator",
                        confidence_score=confidence,
                        is_public_business_contact=True,
                        source_url=cand.source_url,
                        source_key=cand.source_key,
                        extraction_version=self.extraction_version,
                        run_id=run_id,
                        metadata_json={
                            "mx_status": email_res.mx_status,
                            "mx_hosts": list(email_res.mx_hosts),
                            "smtp_probed": False,
                        },
                    )
                    contacts_persisted += 1
                    if email_res.validation_status == "verified":
                        verified_count += 1
                    audit_repo.record_provenance(
                        entity_type="business_contact",
                        entity_id=str(contact_row.id),
                        field_name="email",
                        source_key=cand.source_key or "stage_2_enrichment",
                        observation_id=cand.source_observation_id,
                        extraction_version=self.extraction_version,
                        confidence=confidence,
                    )
                    artifact_rows.append(
                        {
                            "canonical_org_id": org.canonical_org_id,
                            "contact_id": str(contact_row.id),
                            "contact_type": "email",
                            "value_preview": redact_contact_preview(email_res.normalized_email),
                            "validation_status": email_res.validation_status,
                            "confidence": confidence,
                        }
                    )

                elif cand.contact_type == "phone":
                    phone_res = validate_business_phone(
                        cand.raw_value,
                        default_country=org.country_code,
                    )
                    if not phone_res.is_possible or not phone_res.normalized_e164:
                        invalid_rejected += 1
                        continue

                    dedupe_key = ("phone", phone_res.normalized_e164)
                    if dedupe_key in seen_keys:
                        continue
                    seen_keys.add(dedupe_key)

                    role = classify_role(cand.raw_role_title, contact_type="phone")
                    privacy = self._privacy.evaluate_contact_privacy(
                        session,
                        contact_type="phone",
                        normalized_value=phone_res.normalized_e164,
                        role_classification=role,
                        is_public_disclosure=cand.is_public_disclosure,
                        flagged_personal_private=cand.flagged_personal_private,
                    )
                    if not privacy.allowed:
                        if privacy.status == "suppressed":
                            suppressed_blocked += 1
                        else:
                            privacy_rejected += 1
                        audit_repo.record_event(
                            actor="stage_4_contacts",
                            action=f"contact_{privacy.status}_blocked",
                            resource_type="business_contact",
                            resource_id=redact_contact_preview(phone_res.normalized_e164),
                            correlation_id=run_id,
                            metadata_json={
                                "canonical_org_id": org.canonical_org_id,
                                "contact_type": "phone",
                                "reason": privacy.reason,
                                "value_sha256": privacy.value_sha256,
                            },
                        )
                        continue

                    confidence = score_phone_contact(
                        phone_res,
                        source_corroborated=cand.website_verified,
                    )
                    contact_row = contacts_repo.upsert_contact(
                        canonical_org_uuid=org.id,
                        contact_type="phone",
                        normalized_value=phone_res.normalized_e164,
                        value_sha256=privacy.value_sha256,
                        raw_value=cand.raw_value,
                        source_observation_id=cand.source_observation_id,
                        enriched_observation_id=cand.enriched_observation_id,
                        raw_role_title=cand.raw_role_title,
                        normalized_role=role.normalized_role,
                        department=role.department,
                        seniority_level=role.seniority_level,
                        is_role_based_contact=role.is_role_based,
                        syntax_valid=phone_res.is_valid,
                        validation_status=phone_res.validation_status,
                        validation_method="phonenumbers_e164",
                        phone_country_code=phone_res.country_code,
                        confidence_score=confidence,
                        is_public_business_contact=True,
                        source_url=cand.source_url,
                        source_key=cand.source_key,
                        extraction_version=self.extraction_version,
                        run_id=run_id,
                        metadata_json={
                            "number_type": phone_res.number_type,
                            "country_matches_org": phone_res.country_matches_org,
                        },
                    )
                    contacts_persisted += 1
                    if phone_res.validation_status == "verified":
                        verified_count += 1
                    audit_repo.record_provenance(
                        entity_type="business_contact",
                        entity_id=str(contact_row.id),
                        field_name="phone",
                        source_key=cand.source_key or "stage_1_raw",
                        observation_id=cand.source_observation_id,
                        extraction_version=self.extraction_version,
                        confidence=confidence,
                    )
                    artifact_rows.append(
                        {
                            "canonical_org_id": org.canonical_org_id,
                            "contact_id": str(contact_row.id),
                            "contact_type": "phone",
                            "value_preview": redact_contact_preview(phone_res.normalized_e164),
                            "validation_status": phone_res.validation_status,
                            "confidence": confidence,
                        }
                    )

                elif cand.contact_type == "leadership":
                    role = classify_role(cand.raw_role_title, contact_type="leadership")
                    norm_key = f"{(cand.full_name or '').strip().lower()}|{(role.normalized_role or '').lower()}"
                    dedupe_key = ("leadership", norm_key)
                    if dedupe_key in seen_keys or not norm_key.strip("|"):
                        continue
                    seen_keys.add(dedupe_key)

                    val_hash = hash_contact_value(norm_key)
                    confidence = score_leadership_contact(
                        role,
                        website_verified=cand.website_verified,
                        has_source_url=bool(cand.source_url),
                    )
                    contact_row = contacts_repo.upsert_contact(
                        canonical_org_uuid=org.id,
                        contact_type="leadership",
                        normalized_value=norm_key,
                        value_sha256=val_hash,
                        raw_value=cand.raw_value,
                        source_observation_id=cand.source_observation_id,
                        enriched_observation_id=cand.enriched_observation_id,
                        full_name=cand.full_name,
                        raw_role_title=cand.raw_role_title,
                        normalized_role=role.normalized_role,
                        department=role.department,
                        seniority_level=role.seniority_level,
                        is_role_based_contact=role.is_role_based,
                        syntax_valid=True,
                        validation_status="verified" if cand.website_verified else "unverified",
                        validation_method="public_corporate_disclosure",
                        confidence_score=confidence,
                        is_public_business_contact=True,
                        source_url=cand.source_url,
                        source_key=cand.source_key,
                        extraction_version=self.extraction_version,
                        run_id=run_id,
                        metadata_json={"website_verified": cand.website_verified},
                    )
                    contacts_persisted += 1
                    if contact_row.validation_status == "verified":
                        verified_count += 1
                    audit_repo.record_provenance(
                        entity_type="business_contact",
                        entity_id=str(contact_row.id),
                        field_name="leadership_role",
                        source_key=cand.source_key or "stage_2_enrichment",
                        observation_id=cand.source_observation_id,
                        extraction_version=self.extraction_version,
                        confidence=confidence,
                    )

        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        safe_run = "".join(ch if ch.isalnum() or ch in "-_" else "_" for ch in run_id)
        artifact_path = self._contacts_dir / f"stage4_{safe_run}_{ts}.json"
        artifact_path.write_text(
            json.dumps(
                {
                    "run_id": run_id,
                    "extraction_version": self.extraction_version,
                    "organizations_evaluated": len(orgs),
                    "contacts_persisted": contacts_persisted,
                    "verified_contacts_count": verified_count,
                    "suppressed_blocked_count": suppressed_blocked,
                    "privacy_rejected_count": privacy_rejected,
                    "invalid_rejected_count": invalid_rejected,
                    "contacts": artifact_rows,
                },
                indent=2,
            ),
            encoding="utf-8",
        )

        _logger.info(
            "Stage 4 contact intelligence batch completed",
            extra={
                "correlation_id": run_id,
                "metadata": {
                    "organizations_evaluated": len(orgs),
                    "contacts_persisted": contacts_persisted,
                    "verified_contacts_count": verified_count,
                    "suppressed_blocked_count": suppressed_blocked,
                    "privacy_rejected_count": privacy_rejected,
                },
            },
        )
        return Stage4ContactSummary(
            run_id=run_id,
            extraction_version=self.extraction_version,
            organizations_evaluated=len(orgs),
            contacts_persisted=contacts_persisted,
            verified_contacts_count=verified_count,
            suppressed_blocked_count=suppressed_blocked,
            privacy_rejected_count=privacy_rejected,
            invalid_rejected_count=invalid_rejected,
            artifact_uri=str(artifact_path),
        )
