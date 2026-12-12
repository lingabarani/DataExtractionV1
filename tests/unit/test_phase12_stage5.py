"""Phase 12 Stage 5 unit tests: field, provenance, freshness, duplicates, quarantine, revalidate."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker

from packages.agents.stage_5_validation import (
    Stage5ValidationService,
    check_organization_duplicates,
    check_organization_freshness,
    check_organization_provenance,
    validate_organization_fields,
)
from packages.database.base import Base
from packages.database.domains import ALL_DOMAINS
from packages.database.models import (
    BusinessContact,
    CanonicalOrganization,
    OrganizationSourceLink,
    QuarantineRecord,
    RawObservation,
    SourceDefinition,
    SourcePolicy,
    ValidationResult,
)
from packages.database.repositories import ValidationQualityRepository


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


def test_field_validator_us_mx_and_invalid_inputs() -> None:
    us_org = CanonicalOrganization(
        canonical_org_id="org-us-1",
        canonical_name="Lone Star Precision Manufacturing LLC",
        normalized_name="lone star precision manufacturing",
        primary_domain="lonestarprecision.com",
        normalized_phone="+15125550141",
        country_code="US",
        state_code="TX",
        city="Austin",
        postal_code="78701",
        taxonomy_code="332710",
    )
    us_out = validate_organization_fields(us_org)
    assert us_out.failed_rules == ()
    assert us_out.field_score == 1.0

    mx_org = CanonicalOrganization(
        canonical_org_id="org-mx-1",
        canonical_name="Grupo Industrial Reforma S.A. de C.V.",
        normalized_name="grupo industrial reforma",
        primary_domain="reforma-ind.mx",
        normalized_phone="+525541628800",
        country_code="MX",
        state_code="CMX",
        city="Ciudad de Mexico",
        postal_code="06600",
        taxonomy_code="332710",
    )
    mx_out = validate_organization_fields(mx_org)
    assert mx_out.failed_rules == ()
    assert mx_out.field_score == 1.0

    bad_org = CanonicalOrganization(
        canonical_org_id="org-bad-1",
        canonical_name="Unknown",
        normalized_name="unknown",
        country_code="FR",
        state_code="ZZ",
        postal_code="ABC",
    )
    bad_out = validate_organization_fields(bad_org)
    assert "RULE_CRITICAL_NAME_MISSING" in bad_out.failed_rules
    assert "RULE_GEO_OUT_OF_SCOPE" in bad_out.failed_rules
    assert "RULE_STATE_INVALID_FOR_COUNTRY" in bad_out.failed_rules
    assert "RULE_POSTAL_FORMAT_INVALID" in bad_out.failed_rules


def test_freshness_sla_and_retention_decay() -> None:
    now = datetime(2026, 12, 9, tzinfo=timezone.utc)

    fresh = check_organization_freshness(
        newest_observed_at=now - timedelta(days=10),
        fallback_updated_at=now,
        max_age_days=180,
        retention_days=365,
        reference_time=now,
    )
    assert fresh.passed is True
    assert fresh.freshness_score == 1.0

    stale = check_organization_freshness(
        newest_observed_at=now - timedelta(days=95),
        fallback_updated_at=now,
        max_age_days=180,
        retention_days=90,
        reference_time=now,
    )
    assert stale.passed is False
    assert stale.freshness_score == 0.0
    assert "RULE_FRESHNESS_EXPIRED" in stale.failed_rules


def _seed_org_with_source(
    session: Session,
    *,
    tag: str,
    name: str,
    country_code: str = "US",
    state_code: str = "CA",
    city: str | None = "San Francisco",
    postal_code: str | None = "94104",
    domain: str | None = None,
    phone: str | None = "+14158904120",
    taxonomy_code: str | None = "541511",
    collected_at: datetime | None = None,
    source_key: str = "google_maps_places",
    policy_approved: bool = True,
    add_contact: bool = True,
) -> CanonicalOrganization:
    src = session.scalar(select(SourceDefinition).where(SourceDefinition.source_key == source_key))
    if src is None:
        src = SourceDefinition(
            source_key=source_key,
            channel="google_maps" if "google" in source_key else "open_directory",
            display_name=source_key,
            connector_class="tests.StubConnector",
            base_url="https://example.com",
            enabled=True,
        )
        session.add(src)
        session.flush()
        session.add(
            SourcePolicy(
                source_id=src.id,
                policy_version=f"v1-{tag}",
                approved=policy_approved,
                allowed_countries=["US", "MX"],
                retention_days=365,
                allow_live_collection=False,
            )
        )
        session.flush()

    obs = RawObservation(
        source_id=src.id,
        source_key=src.source_key,
        source_channel=src.channel,
        run_id=f"run-{tag}",
        external_record_id=f"ext-{tag}",
        country_code=country_code,
        state_code=state_code,
        payload_sha256=f"sha-{tag}",
        payload_json={"business_name": name},
        collected_at=collected_at or datetime.now(timezone.utc),
    )
    session.add(obs)
    session.flush()

    org = CanonicalOrganization(
        canonical_org_id=f"org-{tag}",
        canonical_name=name,
        normalized_name=name.lower(),
        primary_domain=domain,
        normalized_phone=phone,
        country_code=country_code,
        state_code=state_code,
        city=city,
        postal_code=postal_code,
        taxonomy_code=taxonomy_code,
        status="active",
        source_count=1,
        confidence_score=0.92,
    )
    session.add(org)
    session.flush()

    session.add(
        OrganizationSourceLink(
            canonical_org_uuid=org.id,
            observation_id=obs.id,
            source_id=src.id,
            source_key=src.source_key,
            source_channel=src.channel,
            external_record_id=obs.external_record_id,
        )
    )
    if add_contact and domain:
        session.add(
            BusinessContact(
                canonical_org_uuid=org.id,
                source_observation_id=obs.id,
                contact_key=uuid.uuid4().hex,
                contact_type="email",
                raw_value=f"sales@{domain}",
                normalized_value=f"sales@{domain}",
                value_sha256=uuid.uuid4().hex,
                email_domain=domain,
                domain_matches_org=True,
                syntax_valid=True,
                mx_valid=True,
                validation_status="verified",
                validation_method="email_validator+dns_mx",
                confidence_score=0.95,
            )
        )
    session.flush()
    return org


def test_provenance_blocks_banned_osm_and_duplicate_detects_domain_collision(
    sqlite_session: Session,
) -> None:
    org_osm = _seed_org_with_source(
        sqlite_session,
        tag="osm1",
        name="Forbidden OSM Entity",
        domain="osm-entity.example",
        source_key="osm_overpass_mirror",
        policy_approved=True,
    )
    prov_osm = check_organization_provenance(sqlite_session, org_osm)
    assert prov_osm.banned_source_detected is True
    assert prov_osm.passed is False
    assert "RULE_CRITICAL_BANNED_SOURCE" in prov_osm.failed_rules

    org_a = _seed_org_with_source(
        sqlite_session,
        tag="dupa",
        name="Duplicate Alpha Corp",
        domain="shared-collision.example",
    )
    org_b = _seed_org_with_source(
        sqlite_session,
        tag="dupb",
        name="Duplicate Beta Corp",
        domain="shared-collision.example",
    )
    dup_res = check_organization_duplicates(sqlite_session, org_a)
    assert dup_res.passed is False
    assert "RULE_DUPLICATE_ACTIVE_CONFLICT" in dup_res.failed_rules
    assert dup_res.conflicts[0]["conflicting_org_uuid"] == str(org_b.id)


def test_stage5_approval_quarantine_rejection_and_revalidation(
    sqlite_session: Session,
    tmp_path: Path,
) -> None:
    now = datetime.now(timezone.utc)
    good_org = _seed_org_with_source(
        sqlite_session,
        tag="good1",
        name="Pacific Bay Software LLC",
        domain="pacificbay.example",
        collected_at=now - timedelta(days=5),
    )
    stale_org = _seed_org_with_source(
        sqlite_session,
        tag="stale1",
        name="Old Stale Foundry Inc",
        domain="oldfoundry.example",
        collected_at=now - timedelta(days=250),
        add_contact=False,
    )
    bad_geo_org = _seed_org_with_source(
        sqlite_session,
        tag="geo1",
        name="Parisian Bakery SARL",
        country_code="FR",
        state_code="IDF",
        postal_code="75001",
        domain="parisbakery.example",
        phone=None,
        add_contact=False,
    )

    service = Stage5ValidationService(
        staging_root=tmp_path / "staging",
        quarantine_root=tmp_path / "quarantine",
    )
    summary = service.validate_organizations(
        sqlite_session,
        run_id="stage5-unit-1",
        canonical_org_uuids=[good_org.id, stale_org.id, bad_geo_org.id],
    )
    assert summary.organizations_evaluated == 3
    assert summary.approved_count == 1
    assert summary.quarantined_count == 1
    assert summary.rejected_count == 1

    repo = ValidationQualityRepository(sqlite_session)
    approved_rows = repo.list_approved_for_publication()
    assert [r.canonical_org_uuid for r in approved_rows] == [good_org.id]

    q_rec = repo.get_quarantine_for_org(stale_org.id)
    assert q_rec is not None
    assert q_rec.status == "quarantined"
    assert q_rec.quarantine_artifact_uri is not None
    artifact_data = json.loads(Path(q_rec.quarantine_artifact_uri).read_text(encoding="utf-8"))
    assert "RULE_FRESHNESS_EXPIRED" in artifact_data["failed_rules"]

    # Remediate the stale observation timestamp cleanly, then revalidate quarantine queue
    stale_link = sqlite_session.scalar(
        select(OrganizationSourceLink).where(
            OrganizationSourceLink.canonical_org_uuid == stale_org.id
        )
    )
    assert stale_link is not None
    stale_obs = sqlite_session.scalar(
        select(RawObservation).where(RawObservation.id == stale_link.observation_id)
    )
    assert stale_obs is not None
    stale_obs.collected_at = now - timedelta(days=2)
    sqlite_session.flush()

    reval_summary = service.revalidate_quarantined(
        sqlite_session,
        run_id="stage5-unit-reval-1",
    )
    assert reval_summary.organizations_evaluated == 1
    assert reval_summary.approved_count == 1
    assert reval_summary.quarantined_count == 0

    updated_val = repo.get_for_org(stale_org.id)
    assert isinstance(updated_val, ValidationResult)
    assert updated_val.approved_for_publication is True
    assert updated_val.revalidation_count == 1

    updated_q = sqlite_session.scalar(
        select(QuarantineRecord).where(QuarantineRecord.canonical_org_uuid == stale_org.id)
    )
    assert updated_q is not None
    assert updated_q.status == "revalidated_approved"
    assert updated_q.revalidation_attempts == 1
