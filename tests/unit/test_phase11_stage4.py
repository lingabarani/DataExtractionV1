"""Phase 11 Stage 4 unit & privacy tests: roles, email/MX (zero SMTP), phone, suppression."""

from __future__ import annotations

import json
import smtplib
import uuid
from pathlib import Path
from typing import Iterator

import dns.resolver
import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker

from packages.agents.stage_4_contacts import (
    PrivacyPolicyEngine,
    Stage4ContactService,
    classify_role,
    score_email_contact,
    score_phone_contact,
    validate_business_email,
    validate_business_phone,
)
from packages.database.base import Base
from packages.database.domains import ALL_DOMAINS
from packages.database.models import (
    AuditEvent,
    BusinessContact,
    CanonicalOrganization,
    EnrichedCompanyObservation,
    FieldProvenance,
    OrganizationSourceLink,
    RawObservation,
    SourceDefinition,
)
from packages.database.repositories import SuppressionRepository


@pytest.fixture()
def sqlite_session() -> Iterator[Session]:
    schema_map = {schema_name: None for schema_name in ALL_DOMAINS}
    engine = create_engine("sqlite:///:memory:").execution_options(
        schema_translate_map=schema_map
    )
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    session = factory()
    try:
        yield session
        session.commit()
    finally:
        session.close()
        engine.dispose()


def test_bilingual_us_mx_role_classification() -> None:
    desk_es = classify_role(email_local_part="ventas", contact_type="email")
    assert desk_es.is_role_based is True
    assert desk_es.department == "sales"
    assert desk_es.seniority_level == "corporate_desk"

    mx_exec = classify_role("Director General")
    assert mx_exec.seniority_level == "c_suite"
    assert mx_exec.department == "executive"
    assert mx_exec.is_role_based is False

    us_vp = classify_role("Vice President of Engineering")
    assert us_vp.seniority_level == "vp"
    assert us_vp.department == "engineering"


def test_email_mx_and_zero_smtp_probing(monkeypatch: pytest.MonkeyPatch) -> None:
    def _forbid_smtp(*args: object, **kwargs: object) -> None:
        raise AssertionError("SMTP probing is strictly forbidden in Stage 4!")

    monkeypatch.setattr(smtplib, "SMTP", _forbid_smtp)
    monkeypatch.setattr(smtplib, "SMTP_SSL", _forbid_smtp)

    ok_res = validate_business_email(
        "Sales@PacificBay.com",
        org_domain="pacificbay.com",
        check_mx=True,
        mx_resolver=lambda d: ["aspmx.l.google.com"] if d == "pacificbay.com" else [],
    )
    assert ok_res.syntax_valid is True
    assert ok_res.mx_valid is True
    assert ok_res.domain_matches_org is True
    assert ok_res.validation_status == "verified"

    def _nxdomain(domain: str) -> list[str]:
        raise dns.resolver.NXDOMAIN()

    bad_mx = validate_business_email(
        "contact@nonexistent-corp-xyz.example",
        check_mx=True,
        mx_resolver=_nxdomain,
    )
    assert bad_mx.syntax_valid is True
    assert bad_mx.mx_valid is False
    assert bad_mx.validation_status == "invalid"

    disposable = validate_business_email("temp@mailinator.com", check_mx=False)
    assert disposable.is_disposable is True
    assert disposable.validation_status == "invalid"


def test_us_and_mx_phone_validation_and_scoring() -> None:
    us_phone = validate_business_phone("(415) 890-4120", default_country="US")
    assert us_phone.is_valid is True
    assert us_phone.normalized_e164 == "+14158904120"
    assert us_phone.country_matches_org is True
    assert us_phone.validation_status == "verified"

    mx_phone = validate_business_phone("55 4162 8800", default_country="MX")
    assert mx_phone.is_valid is True
    assert mx_phone.normalized_e164 == "+525541628800"
    assert mx_phone.country_code == "MX"

    bad_phone = validate_business_phone("123-not-a-phone", default_country="US")
    assert bad_phone.is_possible is False
    assert bad_phone.validation_status == "invalid"

    verified_email = validate_business_email(
        "info@pacificbay.com",
        org_domain="pacificbay.com",
        check_mx=True,
        mx_resolver=lambda _: ["mx.pacificbay.com"],
    )
    role_info = classify_role(email_local_part="info", contact_type="email")
    assert score_email_contact(verified_email, role_info, source_corroborated=True) >= 0.9
    assert score_phone_contact(us_phone, source_corroborated=True) >= 0.85


def _seed_canonical_org(
    session: Session,
    *,
    tag: str,
    business_contacts: list[dict[str, object]],
    leadership_cues: list[dict[str, object]],
) -> CanonicalOrganization:
    src = SourceDefinition(
        source_key=f"test_src_{tag}",
        channel="google_maps",
        display_name="Test Source",
        connector_class="tests.unit.StubConnector",
        base_url="https://example.com",
        enabled=True,
    )
    session.add(src)
    session.flush()

    raw_obs = RawObservation(
        source_id=src.id,
        source_key=src.source_key,
        source_channel=src.channel,
        run_id=f"run-{tag}",
        external_record_id=f"ext-{tag}",
        country_code="US",
        state_code="CA",
        payload_sha256=f"sha-{tag}",
        payload_json={
            "extracted": {
                "business_name": "Pacific Bay Software LLC",
                "phone": "(415) 890-4120",
                "website": "https://pacificbay.com",
            }
        },
    )
    session.add(raw_obs)
    session.flush()

    enr = EnrichedCompanyObservation(
        observation_id=raw_obs.id,
        source_key=src.source_key,
        source_channel=src.channel,
        run_id=f"run-{tag}",
        extraction_version="2.0.0",
        canonical_domain="pacificbay.com",
        website_url="https://pacificbay.com",
        website_verified=True,
        company_name="Pacific Bay Software LLC",
        business_contacts_json=business_contacts,
        leadership_cues_json=leadership_cues,
    )
    session.add(enr)
    session.flush()

    org = CanonicalOrganization(
        canonical_org_id=f"org-{tag}",
        canonical_name="Pacific Bay Software LLC",
        normalized_name="pacific bay software",
        primary_domain="pacificbay.com",
        normalized_phone="+14158904120",
        country_code="US",
        state_code="CA",
        status="active",
        source_count=1,
        confidence_score=0.95,
    )
    session.add(org)
    session.flush()

    link = OrganizationSourceLink(
        canonical_org_uuid=org.id,
        observation_id=raw_obs.id,
        enriched_observation_id=enr.id,
        source_id=src.id,
        source_key=src.source_key,
        source_channel=src.channel,
        external_record_id=raw_obs.external_record_id,
    )
    session.add(link)
    session.flush()
    return org


def test_stage4_privacy_suppression_redaction_and_idempotency(
    sqlite_session: Session,
    tmp_path: Path,
) -> None:
    suppressions = SuppressionRepository(sqlite_session)
    suppressions.register_suppression(
        identifier="optout@pacificbay.com",
        identifier_type="email",
        reason="gdpr_opt_out",
    )

    org = _seed_canonical_org(
        sqlite_session,
        tag=uuid.uuid4().hex[:6],
        business_contacts=[
            {"contact_type": "email", "value": "sales@pacificbay.com", "label": "Sales Desk"},
            {"contact_type": "email", "value": "optout@pacificbay.com", "label": "Opt Out"},
            {
                "contact_type": "email",
                "value": "john.private@gmail.com",
                "label": "Personal Account",
            },
            {
                "contact_type": "email",
                "value": "private.flag@pacificbay.com",
                "personal_private": True,
                "is_public_disclosure": False,
            },
            {"contact_type": "email", "value": "bad@@email", "label": "Broken"},
        ],
        leadership_cues=[
            {"name": "Elena Navarro", "role_title": "CEO", "source_url": "https://pacificbay.com/about"}
        ],
    )

    service = Stage4ContactService(
        check_mx=True,
        mx_resolver=lambda domain: (
            [f"mx1.{domain}"] if domain in {"pacificbay.com", "gmail.com"} else []
        ),
        staging_root=tmp_path,
    )
    summary = service.process_organizations(
        sqlite_session,
        run_id="stage4-unit-1",
        canonical_org_uuids=[org.id],
    )
    assert summary.organizations_evaluated == 1
    assert summary.suppressed_blocked_count == 1
    assert summary.privacy_rejected_count == 2
    assert summary.invalid_rejected_count == 1
    # 1 approved email (sales@), 1 phone (+14158904120), 1 leadership (Elena Navarro)
    assert summary.contacts_persisted == 3
    assert summary.verified_contacts_count == 3

    contacts = list(
        sqlite_session.scalars(
            select(BusinessContact).where(BusinessContact.canonical_org_uuid == org.id)
        ).all()
    )
    values = {c.normalized_value for c in contacts}
    assert "sales@pacificbay.com" in values
    assert "+14158904120" in values
    assert "elena navarro|ceo" in values
    assert "optout@pacificbay.com" not in values
    assert "john.private@gmail.com" not in values
    assert "private.flag@pacificbay.com" not in values

    # Verify zero plaintext suppressed email/phone leaked in AuditEvent or staging artifact
    assert summary.artifact_uri is not None
    artifact_text = Path(summary.artifact_uri).read_text(encoding="utf-8")
    assert "optout@pacificbay.com" not in artifact_text
    assert "sales@pacificbay.com" not in artifact_text
    parsed_artifact = json.loads(artifact_text)
    assert parsed_artifact["suppressed_blocked_count"] == 1

    events = list(sqlite_session.scalars(select(AuditEvent)).all())
    serialized_events = json.dumps([e.metadata_json for e in events])
    assert "optout@pacificbay.com" not in serialized_events
    assert "john.private@gmail.com" not in serialized_events

    prov_rows = list(sqlite_session.scalars(select(FieldProvenance)).all())
    assert len(prov_rows) >= 3

    # Idempotent second run does not create duplicate contacts
    summary2 = service.process_organizations(
        sqlite_session,
        run_id="stage4-unit-2",
        canonical_org_uuids=[org.id],
    )
    assert summary2.contacts_persisted == 3
    contacts_after = list(
        sqlite_session.scalars(
            select(BusinessContact).where(BusinessContact.canonical_org_uuid == org.id)
        ).all()
    )
    assert len(contacts_after) == 3

    # Post-collection domain suppression redacts existing active domain contacts
    impacted = PrivacyPolicyEngine().register_and_apply_suppression(
        sqlite_session,
        identifier="pacificbay.com",
        identifier_type="domain",
        reason="company_takedown",
    )
    assert impacted == 1
    redacted_sales = sqlite_session.scalar(
        select(BusinessContact).where(
            BusinessContact.canonical_org_uuid == org.id,
            BusinessContact.contact_type == "email",
        )
    )
    assert redacted_sales is not None
    assert redacted_sales.is_suppressed is True
    assert redacted_sales.normalized_value.startswith("[SUPPRESSED]:")
    assert redacted_sales.raw_value == "[SUPPRESSED]"
