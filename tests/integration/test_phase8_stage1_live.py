"""Phase 8 live Stage 1 integration tests: Temporal channel isolation, Postgres, & MinIO."""

from __future__ import annotations

import asyncio
import uuid
from pathlib import Path

import pytest
from sqlalchemy import select
from temporalio.client import WorkflowFailureError
from temporalio.worker import Replayer

from packages.agents.stage_1_discovery.base_connector import SourceChannel
from packages.agents.stage_1_discovery.bootstrap import sync_builtin_stage1_sources
from packages.agents.stage_1_discovery.google_maps.connector import GOOGLE_MAPS_SOURCE_KEY
from packages.agents.stage_1_discovery.google_maps.workflow import (
    GoogleMapsDiscoveryWorkflow,
    GoogleMapsWorkflowInput,
    google_maps_task_queue,
)
from packages.agents.stage_1_discovery.monitoring import Stage1MonitoringService
from packages.agents.stage_1_discovery.open_directories.connectors import (
    INEGI_DENUE_SOURCE_KEY,
    SEC_EDGAR_SOURCE_KEY,
)
from packages.agents.stage_1_discovery.open_directories.workflow import (
    OpenDirectoryDiscoveryWorkflow,
    OpenDirectoryWorkflowInput,
    open_directories_task_queue,
)
from packages.core.config import reload_settings
from packages.database.models import (
    CollectionCheckpoint,
    DeadLetterRecord,
    RawObservation,
    SourceDefinition,
)
from packages.database.session import reset_engine, session_scope
from packages.integrations.minio import ObjectStorageClient
from packages.integrations.temporal import connect_temporal_client
from packages.workflows.workers import build_workers_for_roles, run_workers_in_background


def _load_local_settings(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("DEX_SKIP_DOTENV", "false")
    return reload_settings()


async def test_live_stage1_independent_workflows_and_failure_isolation(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    settings = _load_local_settings(monkeypatch)
    reset_engine()

    with session_scope(settings) as session:
        synced_keys = sync_builtin_stage1_sources(
            session,
            approved_policy=True,
            approved_by="phase8_live_test",
            allow_live_collection=False,
        )
        assert set(synced_keys) == {
            GOOGLE_MAPS_SOURCE_KEY,
            SEC_EDGAR_SOURCE_KEY,
            INEGI_DENUE_SOURCE_KEY,
        }

    client = await connect_temporal_client(settings)
    prefix = f"dex-p8-{uuid.uuid4().hex[:8]}"
    workers = build_workers_for_roles(
        client,
        roles=["stage_1_google_maps", "stage_1_open_directories"],
        task_queue_prefix=prefix,
        settings=settings,
    )

    tag = uuid.uuid4().hex[:8]
    gmaps_run_id = f"p8-gm-ok-{tag}"
    gmaps_fail_run_id = f"p8-gm-fail-{tag}"
    sec_run_id = f"p8-sec-{tag}"
    denue_run_id = f"p8-denue-{tag}"

    try:
        async with run_workers_in_background(workers):
            # 1. Execute Google Maps + Open Directories concurrently on separate task queues
            gm_handle = await client.start_workflow(
                GoogleMapsDiscoveryWorkflow.run,
                GoogleMapsWorkflowInput(
                    run_id=gmaps_run_id,
                    source_key=GOOGLE_MAPS_SOURCE_KEY,
                    country_code="US",
                    tile_id=f"tile-{tag}",
                    page_size=2,
                    max_pages=5,
                    mode="fixture",
                    raw_root_override=str(tmp_path),
                ),
                id=f"{gmaps_run_id}-wf",
                task_queue=google_maps_task_queue(prefix),
            )
            sec_handle = await client.start_workflow(
                OpenDirectoryDiscoveryWorkflow.run,
                OpenDirectoryWorkflowInput(
                    run_id=sec_run_id,
                    source_key=SEC_EDGAR_SOURCE_KEY,
                    country_code="US",
                    page_size=2,
                    max_pages=5,
                    mode="fixture",
                    raw_root_override=str(tmp_path),
                ),
                id=f"{sec_run_id}-wf",
                task_queue=open_directories_task_queue(prefix),
            )
            denue_handle = await client.start_workflow(
                OpenDirectoryDiscoveryWorkflow.run,
                OpenDirectoryWorkflowInput(
                    run_id=denue_run_id,
                    source_key=INEGI_DENUE_SOURCE_KEY,
                    country_code="MX",
                    page_size=2,
                    max_pages=5,
                    mode="fixture",
                    raw_root_override=str(tmp_path),
                ),
                id=f"{denue_run_id}-wf",
                task_queue=open_directories_task_queue(prefix),
            )

            gm_res, sec_res, denue_res = await asyncio.gather(
                gm_handle.result(),
                sec_handle.result(),
                denue_handle.result(),
            )
            assert gm_res.completed is True
            assert gm_res.records_inserted == 4
            assert sec_res.completed is True
            assert sec_res.records_inserted == 4
            assert denue_res.completed is True
            assert denue_res.records_inserted == 2

            # Replay check on both live Stage 1 channel workflow histories
            await Replayer(workflows=[GoogleMapsDiscoveryWorkflow]).replay_workflow(
                await gm_handle.fetch_history()
            )
            await Replayer(workflows=[OpenDirectoryDiscoveryWorkflow]).replay_workflow(
                await sec_handle.fetch_history()
            )

            # 2. Failure isolation: unauthorized live Google Maps workflow fails independently
            with pytest.raises(WorkflowFailureError):
                await client.execute_workflow(
                    GoogleMapsDiscoveryWorkflow.run,
                    GoogleMapsWorkflowInput(
                        run_id=gmaps_fail_run_id,
                        source_key=GOOGLE_MAPS_SOURCE_KEY,
                        country_code="US",
                        tile_id=f"fail-tile-{tag}",
                        mode="live_api",
                        raw_root_override=str(tmp_path),
                    ),
                    id=f"{gmaps_fail_run_id}-wf",
                    task_queue=google_maps_task_queue(prefix),
                )

            # Open Directories channel remains completely healthy after Google Maps failure
            sec_retry_res = await client.execute_workflow(
                OpenDirectoryDiscoveryWorkflow.run,
                OpenDirectoryWorkflowInput(
                    run_id=f"{sec_run_id}-verify",
                    source_key=SEC_EDGAR_SOURCE_KEY,
                    country_code="US",
                    mode="fixture",
                    raw_root_override=str(tmp_path),
                ),
                id=f"{sec_run_id}-verify-wf",
                task_queue=open_directories_task_queue(prefix),
            )
            assert sec_retry_res.completed is True

        # Verify separate physical raw directory trees
        assert (tmp_path / "google_maps" / GOOGLE_MAPS_SOURCE_KEY / gmaps_run_id).exists()
        assert (tmp_path / "open_directories" / SEC_EDGAR_SOURCE_KEY / sec_run_id).exists()
        assert (tmp_path / "open_directories" / INEGI_DENUE_SOURCE_KEY / denue_run_id).exists()

        # Verify PostgreSQL channel isolation and monitoring
        with session_scope(settings) as session:
            reports = Stage1MonitoringService(session).get_all_channel_reports()
            assert reports[SourceChannel.GOOGLE_MAPS.value].raw_observations_count >= 4
            assert reports[SourceChannel.OPEN_DIRECTORY.value].raw_observations_count >= 6
            assert reports[SourceChannel.OPEN_DIRECTORY.value].checkpoints_failed == 0
    finally:
        run_ids_to_clean = (
            gmaps_run_id,
            gmaps_fail_run_id,
            sec_run_id,
            f"{sec_run_id}-verify",
            denue_run_id,
        )
        with session_scope(settings) as session:
            for obs in session.scalars(
                select(RawObservation).where(RawObservation.run_id.in_(run_ids_to_clean))
            ).all():
                session.delete(obs)
            session.flush()
            for cp in session.scalars(
                select(CollectionCheckpoint).where(
                    CollectionCheckpoint.source_key.in_(
                        (GOOGLE_MAPS_SOURCE_KEY, SEC_EDGAR_SOURCE_KEY, INEGI_DENUE_SOURCE_KEY)
                    )
                )
            ).all():
                session.delete(cp)
            for dlq in session.scalars(
                select(DeadLetterRecord).where(DeadLetterRecord.run_id.in_(run_ids_to_clean))
            ).all():
                session.delete(dlq)
            session.flush()
            for src in session.scalars(
                select(SourceDefinition).where(
                    SourceDefinition.source_key.in_(
                        (GOOGLE_MAPS_SOURCE_KEY, SEC_EDGAR_SOURCE_KEY, INEGI_DENUE_SOURCE_KEY)
                    )
                )
            ).all():
                has_obs = session.scalar(
                    select(RawObservation.id)
                    .where(RawObservation.source_id == src.id)
                    .limit(1)
                )
                if has_obs is None:
                    session.delete(src)
        reset_engine()


def test_stage1_minio_channel_prefix_isolation(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify ObjectStorageClient isolates Google Maps and Open Directory raw prefixes on MinIO."""
    from packages.agents.stage_1_discovery.base_connector import (
        DiscoveryPageResult,
        RawListingRecord,
    )
    from packages.agents.stage_1_discovery.google_maps.storage import GoogleMapsRawStore
    from packages.agents.stage_1_discovery.open_directories.storage import OpenDirectoryRawStore

    settings = _load_local_settings(monkeypatch)
    reset_engine()
    store = ObjectStorageClient(settings)
    store.ensure_bucket()

    with session_scope(settings) as session:
        synced_keys = sync_builtin_stage1_sources(session, approved_policy=True)
        assert GOOGLE_MAPS_SOURCE_KEY in synced_keys
        session.commit()

    tag = uuid.uuid4().hex[:8]
    gm_run = f"minio-gm-{tag}"
    od_run = f"minio-od-{tag}"

    try:
        gm_raw = GoogleMapsRawStore(
            raw_root=tmp_path,
            object_store=store,
            mirror_to_object_store=True,
        )
        od_raw = OpenDirectoryRawStore(
            raw_root=tmp_path,
            object_store=store,
            mirror_to_object_store=True,
        )

        with session_scope(settings) as session:
            gm_src = session.scalar(
                select(SourceDefinition).where(SourceDefinition.source_key == GOOGLE_MAPS_SOURCE_KEY)
            )
            od_src = session.scalar(
                select(SourceDefinition).where(SourceDefinition.source_key == SEC_EDGAR_SOURCE_KEY)
            )
            assert gm_src is not None and od_src is not None

            gm_res = gm_raw.persist_page(
                session,
                source_id=gm_src.id,
                source_key=GOOGLE_MAPS_SOURCE_KEY,
                run_id=gm_run,
                page=DiscoveryPageResult(
                    records=[
                        RawListingRecord(
                            external_record_id=f"gm-{tag}",
                            source_key=GOOGLE_MAPS_SOURCE_KEY,
                            source_channel=SourceChannel.GOOGLE_MAPS.value,
                            country_code="US",
                            raw_payload={"id": f"gm-{tag}"},
                            extracted_fields={"business_name": "GM MinIO Test"},
                        )
                    ],
                    raw_response_payload={"ok": True},
                    page_number=1,
                ),
            )
            od_res = od_raw.persist_page(
                session,
                source_id=od_src.id,
                source_key=SEC_EDGAR_SOURCE_KEY,
                run_id=od_run,
                page=DiscoveryPageResult(
                    records=[
                        RawListingRecord(
                            external_record_id=f"od-{tag}",
                            source_key=SEC_EDGAR_SOURCE_KEY,
                            source_channel=SourceChannel.OPEN_DIRECTORY.value,
                            country_code="US",
                            raw_payload={"id": f"od-{tag}"},
                            extracted_fields={"business_name": "OD MinIO Test"},
                        )
                    ],
                    raw_response_payload={"ok": True},
                    page_number=1,
                ),
            )

        assert gm_res.artifact_uri.startswith(f"s3://{settings.s3_bucket_name}/raw/google_maps/")
        assert od_res.artifact_uri.startswith(
            f"s3://{settings.s3_bucket_name}/raw/open_directories/"
        )
        gm_key = gm_res.artifact_uri.replace(f"s3://{settings.s3_bucket_name}/", "")
        od_key = od_res.artifact_uri.replace(f"s3://{settings.s3_bucket_name}/", "")
        assert b"GM MinIO Test" in store.get_bytes(gm_key)
        assert b"OD MinIO Test" in store.get_bytes(od_key)
    finally:
        for key in (
            f"raw/google_maps/{GOOGLE_MAPS_SOURCE_KEY}/{gm_run}/page_0001.jsonl",
            f"raw/open_directories/{SEC_EDGAR_SOURCE_KEY}/{od_run}/page_0001.jsonl",
        ):
            try:
                store._client.delete_object(Bucket=settings.s3_bucket_name, Key=key)
            except Exception:
                pass
        with session_scope(settings) as session:
            for obs in session.scalars(
                select(RawObservation).where(RawObservation.run_id.in_((gm_run, od_run)))
            ).all():
                session.delete(obs)
            session.flush()
            for src in session.scalars(
                select(SourceDefinition).where(
                    SourceDefinition.source_key.in_(
                        (GOOGLE_MAPS_SOURCE_KEY, SEC_EDGAR_SOURCE_KEY, INEGI_DENUE_SOURCE_KEY)
                    )
                )
            ).all():
                has_obs = session.scalar(
                    select(RawObservation.id).where(RawObservation.source_id == src.id).limit(1)
                )
                if has_obs is None:
                    session.delete(src)
        reset_engine()
