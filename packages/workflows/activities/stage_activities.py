"""Foundation activity interfaces for the seven DataExtraction B2B pipeline stages."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

from temporalio import activity

from packages.core.exceptions import ValidationError
from packages.workflows.activities.base import (
    IdempotentExecutionGuard,
    get_activity_logger,
    heartbeat_progress,
    make_idempotency_key,
)
from packages.workflows.contracts import StageExecutionInput, StageExecutionResult, StageName

_IDEMPOTENCY_GUARD = IdempotentExecutionGuard()


def clear_idempotency_cache() -> None:
    """Reset the in-process idempotency guard (intended for isolated test cleanup)."""
    _IDEMPOTENCY_GUARD.clear()


async def _execute_stage_foundation(
    payload: StageExecutionInput,
    *,
    expected_stage: StageName,
    stage_label: str,
) -> StageExecutionResult:
    """Execute an idempotent, heartbeated stage foundation step."""
    if payload.stage != expected_stage.value:
        raise ValidationError(
            f"Stage activity mismatch: expected {expected_stage.value}, got {payload.stage}"
        )

    logger = get_activity_logger(f"packages.workflows.activities.{expected_stage.value}")
    idem_key = make_idempotency_key(
        payload.run_id,
        expected_stage.value,
        source_key=payload.source_key,
    )

    cached = _IDEMPOTENCY_GUARD.get(idem_key)
    if cached is not None:
        logger.info(
            "Duplicate activity execution prevented via idempotency key for %s",
            stage_label,
            extra={"metadata": {"idempotency_key": idem_key}},
        )
        return StageExecutionResult(
            run_id=cached.run_id,
            stage=cached.stage,
            status=cached.status,
            records_processed=cached.records_processed,
            checkpoint_key=cached.checkpoint_key,
            idempotency_key=cached.idempotency_key,
            message=cached.message,
            metadata={**cached.metadata, "duplicate_prevented": True},
        )

    heartbeat_progress(expected_stage.value, step="initialized", processed=0, total=1)
    await asyncio.sleep(0)
    heartbeat_progress(expected_stage.value, step="completed", processed=1, total=1)

    checkpoint_key = f"{expected_stage.value}:{payload.run_id}:{payload.source_key or 'default'}"
    result = StageExecutionResult(
        run_id=payload.run_id,
        stage=expected_stage.value,
        status="completed",
        records_processed=0 if payload.dry_run else 1,
        checkpoint_key=checkpoint_key,
        idempotency_key=idem_key,
        message=f"{stage_label} foundation activity completed (dry_run={payload.dry_run})",
        metadata={
            "tenant_id": payload.tenant_id,
            "country_scope": list(payload.country_scope),
            "dry_run": payload.dry_run,
            "duplicate_prevented": False,
        },
    )
    _IDEMPOTENCY_GUARD.record(idem_key, result)
    logger.info(
        "Completed %s foundation activity",
        stage_label,
        extra={"metadata": {"checkpoint_key": checkpoint_key, "idempotency_key": idem_key}},
    )
    return result


@activity.defn(name=StageName.STAGE_1_DISCOVERY.value)
async def run_stage_1_discovery_activity(payload: StageExecutionInput) -> StageExecutionResult:
    return await _execute_stage_foundation(
        payload,
        expected_stage=StageName.STAGE_1_DISCOVERY,
        stage_label="Stage 1 Multi-Source Discovery",
    )


@activity.defn(name=StageName.STAGE_2_ENRICHMENT.value)
async def run_stage_2_enrichment_activity(payload: StageExecutionInput) -> StageExecutionResult:
    if payload.dry_run:
        return await _execute_stage_foundation(
            payload,
            expected_stage=StageName.STAGE_2_ENRICHMENT,
            stage_label="Stage 2 Company Enrichment",
        )

    from pathlib import Path

    from packages.agents.stage_2_enrichment import (
        AICompanyExtractor,
        SafeWebsiteCrawler,
        Stage2EnrichmentService,
        WebsiteDiscoveryService,
    )
    from packages.core.config import get_settings
    from packages.database.session import session_scope
    from packages.integrations.llm import OllamaClient
    from packages.integrations.searxng import SearXNGClient

    settings = get_settings()
    heartbeat_progress(StageName.STAGE_2_ENRICHMENT.value, step="starting", processed=0, total=1)

    ollama = OllamaClient(settings) if settings.ollama_enabled else None
    searxng = SearXNGClient(settings)
    service = Stage2EnrichmentService(
        settings=settings,
        discovery=WebsiteDiscoveryService(searxng_client=searxng),
        crawler=SafeWebsiteCrawler(),
        extractor=AICompanyExtractor(ollama_client=ollama, allow_deterministic_fallback=True),
        staging_root=(
            Path(str(payload.metadata["staging_root_override"]))
            if "staging_root_override" in payload.metadata
            else None
        ),
    )
    limit = int(payload.metadata.get("batch_limit", 25))
    verify_website = bool(payload.metadata.get("verify_website", True))
    raw_multi_query = payload.metadata.get("enable_multi_query")
    enable_multi_query = True if raw_multi_query is None else bool(raw_multi_query)

    with session_scope(settings) as session:
        if enable_multi_query:
            summary = await service.enrich_pending_organizations(
                session,
                run_id=payload.run_id,
                country_codes=payload.metadata.get("country_codes") or payload.country_scope or None,
                state_codes=payload.metadata.get("state_codes"),
                category_filters=payload.metadata.get("category_filters"),
                limit=limit,
                max_queries_per_org=int(payload.metadata.get("max_queries_per_org", 15)),
                max_subpages=(
                    int(payload.metadata["max_subpages"])
                    if "max_subpages" in payload.metadata
                    else None
                ),
                verify_website=verify_website,
                heartbeat_cb=lambda proc, tot: heartbeat_progress(
                    StageName.STAGE_2_ENRICHMENT.value,
                    step="enriching_organizations",
                    processed=proc,
                    total=max(1, tot),
                ),
            )
        else:
            summary = await service.enrich_pending_observations(
                session,
                run_id=payload.run_id,
                source_key=payload.source_key,
                limit=limit,
                verify_website=verify_website,
            )

    heartbeat_progress(
        StageName.STAGE_2_ENRICHMENT.value,
        step="completed",
        processed=summary.enriched_count,
        total=summary.observations_targeted,
    )
    idem_key = make_idempotency_key(
        payload.run_id,
        StageName.STAGE_2_ENRICHMENT.value,
        source_key=payload.source_key,
    )
    return StageExecutionResult(
        run_id=payload.run_id,
        stage=StageName.STAGE_2_ENRICHMENT.value,
        status="completed",
        records_processed=summary.enriched_count,
        checkpoint_key=f"stage_2:{payload.run_id}:{payload.source_key or 'all'}",
        idempotency_key=idem_key,
        message=(
            f"Stage 2 enriched {summary.enriched_count}/{summary.observations_targeted} "
            f"observations (version={summary.extraction_version})"
        ),
        metadata={
            "extraction_version": summary.extraction_version,
            "blocked_or_unverified_count": summary.blocked_or_unverified_count,
            "failed_count": summary.failed_count,
            "llm_used_count": summary.llm_used_count,
        },
    )


@activity.defn(name=StageName.STAGE_3_RESOLUTION.value)
async def run_stage_3_resolution_activity(payload: StageExecutionInput) -> StageExecutionResult:
    if payload.dry_run:
        return await _execute_stage_foundation(
            payload,
            expected_stage=StageName.STAGE_3_RESOLUTION,
            stage_label="Stage 3 Entity Resolution",
        )

    from pathlib import Path
    from uuid import UUID

    from packages.agents.stage_3_identity import Stage3ResolutionService
    from packages.core.config import get_settings
    from packages.database.session import session_scope

    settings = get_settings()
    heartbeat_progress(StageName.STAGE_3_RESOLUTION.value, step="starting", processed=0, total=1)

    service = Stage3ResolutionService(
        staging_root=(
            Path(str(payload.metadata["staging_root_override"]))
            if "staging_root_override" in payload.metadata
            else None
        )
    )
    raw_obs_ids = payload.metadata.get("observation_ids")
    obs_ids = [UUID(str(val)) for val in raw_obs_ids] if raw_obs_ids else None
    limit = int(payload.metadata.get("batch_limit", 500))

    with session_scope(settings) as session:
        summary = service.resolve_entities(
            session,
            run_id=payload.run_id,
            observation_ids=obs_ids,
            limit=limit,
        )

    heartbeat_progress(
        StageName.STAGE_3_RESOLUTION.value,
        step="completed",
        processed=summary.observations_evaluated,
        total=summary.observations_evaluated,
    )
    idem_key = make_idempotency_key(
        payload.run_id,
        StageName.STAGE_3_RESOLUTION.value,
        source_key=payload.source_key,
    )
    return StageExecutionResult(
        run_id=payload.run_id,
        stage=StageName.STAGE_3_RESOLUTION.value,
        status="completed",
        records_processed=summary.canonical_organizations_count,
        checkpoint_key=f"stage_3:{payload.run_id}",
        idempotency_key=idem_key,
        message=(
            f"Stage 3 resolved {summary.observations_evaluated} observations into "
            f"{summary.canonical_organizations_count} canonical organizations"
        ),
        metadata={
            "resolution_version": summary.resolution_version,
            "observations_evaluated": summary.observations_evaluated,
            "cross_source_clusters_count": summary.cross_source_clusters_count,
            "matched_edges_count": summary.matched_edges_count,
        },
    )


@activity.defn(name=StageName.STAGE_4_CONTACTS.value)
async def run_stage_4_contacts_activity(payload: StageExecutionInput) -> StageExecutionResult:
    if payload.dry_run:
        return await _execute_stage_foundation(
            payload,
            expected_stage=StageName.STAGE_4_CONTACTS,
            stage_label="Stage 4 Contact Intelligence",
        )

    from pathlib import Path
    from uuid import UUID

    from packages.agents.stage_4_contacts import Stage4ContactService
    from packages.core.config import get_settings
    from packages.database.session import session_scope

    settings = get_settings()
    heartbeat_progress(StageName.STAGE_4_CONTACTS.value, step="starting", processed=0, total=1)

    check_mx = bool(payload.metadata.get("check_mx", True))
    service = Stage4ContactService(
        check_mx=check_mx,
        staging_root=(
            Path(str(payload.metadata["staging_root_override"]))
            if "staging_root_override" in payload.metadata
            else None
        ),
    )
    raw_org_ids = payload.metadata.get("canonical_org_uuids")
    org_uuids = [UUID(str(val)) for val in raw_org_ids] if raw_org_ids else None
    limit = int(payload.metadata.get("batch_limit", 250))

    with session_scope(settings) as session:
        summary = service.process_organizations(
            session,
            run_id=payload.run_id,
            canonical_org_uuids=org_uuids,
            limit=limit,
        )

    heartbeat_progress(
        StageName.STAGE_4_CONTACTS.value,
        step="completed",
        processed=summary.organizations_evaluated,
        total=summary.organizations_evaluated,
    )
    idem_key = make_idempotency_key(
        payload.run_id,
        StageName.STAGE_4_CONTACTS.value,
        source_key=payload.source_key,
    )
    return StageExecutionResult(
        run_id=payload.run_id,
        stage=StageName.STAGE_4_CONTACTS.value,
        status="completed",
        records_processed=summary.contacts_persisted,
        checkpoint_key=f"stage_4:{payload.run_id}",
        idempotency_key=idem_key,
        message=(
            f"Stage 4 processed {summary.organizations_evaluated} organizations into "
            f"{summary.contacts_persisted} business contacts "
            f"(verified={summary.verified_contacts_count})"
        ),
        metadata={
            "extraction_version": summary.extraction_version,
            "organizations_evaluated": summary.organizations_evaluated,
            "verified_contacts_count": summary.verified_contacts_count,
            "suppressed_blocked_count": summary.suppressed_blocked_count,
            "privacy_rejected_count": summary.privacy_rejected_count,
            "invalid_rejected_count": summary.invalid_rejected_count,
        },
    )


@activity.defn(name=StageName.STAGE_5_VALIDATION.value)
async def run_stage_5_validation_activity(payload: StageExecutionInput) -> StageExecutionResult:
    if payload.dry_run:
        return await _execute_stage_foundation(
            payload,
            expected_stage=StageName.STAGE_5_VALIDATION,
            stage_label="Stage 5 Unified Validation",
        )

    from pathlib import Path
    from uuid import UUID

    from packages.agents.stage_5_validation import Stage5ValidationService
    from packages.core.config import get_settings
    from packages.database.session import session_scope

    settings = get_settings()
    heartbeat_progress(StageName.STAGE_5_VALIDATION.value, step="starting", processed=0, total=1)

    service = Stage5ValidationService(
        staging_root=(
            Path(str(payload.metadata["staging_root_override"]))
            if "staging_root_override" in payload.metadata
            else None
        ),
        quarantine_root=(
            Path(str(payload.metadata["quarantine_root_override"]))
            if "quarantine_root_override" in payload.metadata
            else None
        ),
    )
    raw_org_ids = payload.metadata.get("canonical_org_uuids")
    org_uuids = [UUID(str(val)) for val in raw_org_ids] if raw_org_ids else None
    limit = int(payload.metadata.get("batch_limit", 250))
    min_score = float(payload.metadata.get("min_approval_score", 0.60))
    max_age_days = int(payload.metadata.get("max_age_days", 180))
    revalidate_only = bool(payload.metadata.get("revalidate_only", False))

    with session_scope(settings) as session:
        if revalidate_only:
            summary = service.revalidate_quarantined(
                session,
                run_id=payload.run_id,
                canonical_org_uuids=org_uuids,
                limit=limit,
                min_approval_score=min_score,
                max_age_days=max_age_days,
            )
        else:
            summary = service.validate_organizations(
                session,
                run_id=payload.run_id,
                canonical_org_uuids=org_uuids,
                limit=limit,
                min_approval_score=min_score,
                max_age_days=max_age_days,
            )

    heartbeat_progress(
        StageName.STAGE_5_VALIDATION.value,
        step="completed",
        processed=summary.organizations_evaluated,
        total=summary.organizations_evaluated,
    )
    idem_key = make_idempotency_key(
        payload.run_id,
        StageName.STAGE_5_VALIDATION.value,
        source_key=payload.source_key,
    )
    return StageExecutionResult(
        run_id=payload.run_id,
        stage=StageName.STAGE_5_VALIDATION.value,
        status="completed",
        records_processed=summary.approved_count,
        checkpoint_key=f"stage_5:{payload.run_id}",
        idempotency_key=idem_key,
        message=(
            f"Stage 5 validated {summary.organizations_evaluated} organizations "
            f"(approved={summary.approved_count}, quarantined={summary.quarantined_count}, "
            f"rejected={summary.rejected_count})"
        ),
        metadata={
            "validation_version": summary.validation_version,
            "organizations_evaluated": summary.organizations_evaluated,
            "approved_count": summary.approved_count,
            "quarantined_count": summary.quarantined_count,
            "rejected_count": summary.rejected_count,
            "average_quality_score": summary.average_quality_score,
        },
    )


@activity.defn(name=StageName.STAGE_6_PUBLICATION.value)
async def run_stage_6_publication_activity(payload: StageExecutionInput) -> StageExecutionResult:
    if payload.dry_run:
        return await _execute_stage_foundation(
            payload,
            expected_stage=StageName.STAGE_6_PUBLICATION,
            stage_label="Stage 6 Master Publication",
        )

    from pathlib import Path
    from uuid import UUID

    from packages.agents.stage_6_publication import (
        DuckLakePublicationAdapter,
        Stage6PublicationService,
    )
    from packages.core.config import get_settings
    from packages.database.session import session_scope
    from packages.integrations.ducklake import DuckLakeClient
    from packages.integrations.s3 import build_object_store

    settings = get_settings()
    heartbeat_progress(StageName.STAGE_6_PUBLICATION.value, step="starting", processed=0, total=1)

    lake_client = DuckLakeClient(
        catalog_path=(
            Path(str(payload.metadata["ducklake_catalog_override"]))
            if "ducklake_catalog_override" in payload.metadata
            else None
        ),
        data_path=(
            Path(str(payload.metadata["ducklake_data_override"]))
            if "ducklake_data_override" in payload.metadata
            else None
        ),
        settings=settings,
    )
    service = Stage6PublicationService(
        object_store=build_object_store(settings),
        ducklake_adapter=DuckLakePublicationAdapter(lake_client),
    )

    raw_org_ids = payload.metadata.get("canonical_org_uuids")
    org_uuids = [UUID(str(val)) for val in raw_org_ids] if raw_org_ids else None
    limit = int(payload.metadata.get("batch_limit", 500))
    idem_override = (
        str(payload.metadata["idempotency_key"])
        if payload.metadata.get("idempotency_key")
        else None
    )
    pub_version = (
        str(payload.metadata["publication_version"])
        if payload.metadata.get("publication_version")
        else None
    )

    with session_scope(settings) as session:
        summary = service.publish_trusted_master(
            session,
            run_id=payload.run_id,
            canonical_org_uuids=org_uuids,
            limit=limit,
            idempotency_key=idem_override,
            publication_version=pub_version,
        )

    heartbeat_progress(
        StageName.STAGE_6_PUBLICATION.value,
        step="completed",
        processed=summary.published_org_count,
        total=max(1, summary.approved_org_count),
    )
    idem_key = make_idempotency_key(
        payload.run_id,
        StageName.STAGE_6_PUBLICATION.value,
        source_key=payload.source_key,
    )
    return StageExecutionResult(
        run_id=payload.run_id,
        stage=StageName.STAGE_6_PUBLICATION.value,
        status="completed",
        records_processed=summary.published_org_count,
        checkpoint_key=f"stage_6:{payload.run_id}:{summary.publication_version or 'empty'}",
        idempotency_key=idem_key,
        message=(
            f"Stage 6 published {summary.published_org_count} organizations and "
            f"{summary.published_contact_count} contacts "
            f"(version={summary.publication_version}, replay={summary.idempotent_replay})"
        ),
        metadata={
            "publication_version": summary.publication_version,
            "manifest_id": str(summary.manifest_id) if summary.manifest_id else None,
            "idempotent_replay": summary.idempotent_replay,
            "resumed_from_partial": summary.resumed_from_partial,
            "ducklake_snapshot_id": summary.ducklake_snapshot_id,
            "parquet_object_uri": summary.parquet_object_uri,
            "manifest_object_uri": summary.manifest_object_uri,
            "reconciled": summary.reconciled,
        },
    )


@activity.defn(name=StageName.STAGE_7_SERVING.value)
async def run_stage_7_serving_activity(payload: StageExecutionInput) -> StageExecutionResult:
    if payload.dry_run:
        return await _execute_stage_foundation(
            payload,
            expected_stage=StageName.STAGE_7_SERVING,
            stage_label="Stage 7 Search Projection",
        )

    from uuid import UUID

    from packages.agents.stage_7_serving import RedisSearchCache, Stage7ProjectionService
    from packages.core.config import get_settings
    from packages.database.session import session_scope

    settings = get_settings()
    heartbeat_progress(StageName.STAGE_7_SERVING.value, step="starting", processed=0, total=1)

    service = Stage7ProjectionService(cache=RedisSearchCache(settings))
    raw_org_ids = payload.metadata.get("canonical_org_uuids")
    org_uuids = [UUID(str(val)) for val in raw_org_ids] if raw_org_ids else None
    tenant_id = str(payload.metadata["tenant_id"]) if payload.metadata.get("tenant_id") else None
    limit = int(payload.metadata.get("batch_limit", 500))

    with session_scope(settings) as session:
        summary = service.project_from_master(
            session,
            run_id=payload.run_id,
            canonical_org_uuids=org_uuids,
            tenant_id=tenant_id,
            limit=limit,
        )

    heartbeat_progress(
        StageName.STAGE_7_SERVING.value,
        step="completed",
        processed=summary.companies_projected,
        total=max(1, summary.companies_projected),
    )
    idem_key = make_idempotency_key(
        payload.run_id,
        StageName.STAGE_7_SERVING.value,
        source_key=payload.source_key,
    )
    return StageExecutionResult(
        run_id=payload.run_id,
        stage=StageName.STAGE_7_SERVING.value,
        status="completed",
        records_processed=summary.companies_projected,
        checkpoint_key=f"stage_7:{payload.run_id}",
        idempotency_key=idem_key,
        message=(
            f"Stage 7 projected {summary.companies_projected} companies and "
            f"{summary.contacts_projected} contacts (cache_v={summary.cache_version})"
        ),
        metadata={
            "companies_projected": summary.companies_projected,
            "contacts_projected": summary.contacts_projected,
            "suppressed_contacts_purged": summary.suppressed_contacts_purged,
            "outbox_events_dispatched": summary.outbox_events_dispatched,
            "cache_version": summary.cache_version,
        },
    )


StageActivityFn = Callable[[StageExecutionInput], Awaitable[StageExecutionResult]]

STAGE_ACTIVITY_MAP: dict[str, StageActivityFn] = {
    StageName.STAGE_1_DISCOVERY.value: run_stage_1_discovery_activity,
    StageName.STAGE_2_ENRICHMENT.value: run_stage_2_enrichment_activity,
    StageName.STAGE_3_RESOLUTION.value: run_stage_3_resolution_activity,
    StageName.STAGE_4_CONTACTS.value: run_stage_4_contacts_activity,
    StageName.STAGE_5_VALIDATION.value: run_stage_5_validation_activity,
    StageName.STAGE_6_PUBLICATION.value: run_stage_6_publication_activity,
    StageName.STAGE_7_SERVING.value: run_stage_7_serving_activity,
}

ALL_STAGE_ACTIVITIES: tuple[StageActivityFn, ...] = tuple(STAGE_ACTIVITY_MAP.values())
