"""Phase 7 unit tests for Temporal queues, retry policies, timeouts, and idempotent activities."""

from __future__ import annotations

import pytest

from packages.core.config import PlatformSettings
from packages.core.exceptions import ValidationError, WorkflowError
from packages.integrations.temporal import (
    TemporalClientConfig,
    connect_temporal_client,
)
from packages.workflows import (
    ALL_STAGE_NAMES,
    ALL_STAGE_WORKFLOWS,
    NON_RETRYABLE_ERROR_TYPES,
    StageExecutionInput,
    StageName,
    build_stage_retry_policy,
    get_stage_timeout_policy,
    master_task_queue,
    stage_task_queue,
)
from packages.workflows.activities import (
    clear_idempotency_cache,
    make_idempotency_key,
    run_stage_1_discovery_activity,
)
from packages.workflows.workers import build_worker_specs, resolve_worker_roles


def test_task_queue_registry_and_worker_specs() -> None:
    settings = PlatformSettings(TEMPORAL_TASK_QUEUE_PREFIX="dex-dev", _env_file=None)  # type: ignore[call-arg]
    t_cfg = TemporalClientConfig.from_settings(settings)

    assert t_cfg.queues.master == "dex-dev-master"
    assert t_cfg.queues.freshness == "dex-dev-freshness"
    assert master_task_queue("dex-dev") == "dex-dev-master"
    assert stage_task_queue(StageName.STAGE_1_DISCOVERY.value, "dex-dev") == "dex-dev-stage-1-discovery"

    all_queues = t_cfg.queues.all_stage_queues
    assert len(all_queues) == 7
    assert len(set(all_queues.values())) == 7

    specs = build_worker_specs(task_queue_prefix="dex-dev")
    assert set(specs.keys()) == {"master", *(f"stage_{i}" for i in range(1, 8))}
    assert len(ALL_STAGE_WORKFLOWS) == 7
    assert len(resolve_worker_roles(["all"], task_queue_prefix="dex-dev")) == 8

    with pytest.raises(ValueError):
        resolve_worker_roles(["unknown_role"])


def test_retry_and_timeout_policies_are_bounded() -> None:
    retry = build_stage_retry_policy()
    assert retry.maximum_attempts == 3
    assert set(NON_RETRYABLE_ERROR_TYPES).issubset(set(retry.non_retryable_error_types or []))

    for stage in ALL_STAGE_NAMES:
        timeouts = get_stage_timeout_policy(stage)
        assert timeouts.start_to_close_timeout.total_seconds() > 0
        assert timeouts.schedule_to_close_timeout >= timeouts.start_to_close_timeout
        assert timeouts.heartbeat_timeout.total_seconds() > 0


async def test_duplicate_activity_execution_is_idempotent() -> None:
    clear_idempotency_cache()
    payload = StageExecutionInput(
        run_id="run-idem-001",
        stage=StageName.STAGE_1_DISCOVERY.value,
        tenant_id="tenant-us",
        source_key="google_maps_us",
        country_scope=["US"],
        dry_run=True,
    )

    k1 = make_idempotency_key("run-idem-001", StageName.STAGE_1_DISCOVERY.value, source_key="google_maps_us")
    k2 = make_idempotency_key("run-idem-001", StageName.STAGE_1_DISCOVERY.value, source_key="google_maps_us")
    assert k1 == k2

    first = await run_stage_1_discovery_activity(payload)
    second = await run_stage_1_discovery_activity(payload)

    assert first.status == "completed"
    assert first.metadata["duplicate_prevented"] is False
    assert second.status == "completed"
    assert second.idempotency_key == first.idempotency_key
    assert second.metadata["duplicate_prevented"] is True


async def test_stage_activity_rejects_mismatched_stage() -> None:
    payload = StageExecutionInput(
        run_id="run-bad-stage",
        stage=StageName.STAGE_2_ENRICHMENT.value,
    )
    with pytest.raises(ValidationError):
        await run_stage_1_discovery_activity(payload)


async def test_connect_temporal_client_raises_workflow_error_when_unreachable() -> None:
    bad_settings = PlatformSettings(TEMPORAL_HOST="127.0.0.1:59999", _env_file=None)  # type: ignore[call-arg]
    with pytest.raises(WorkflowError):
        await connect_temporal_client(bad_settings, retry_attempts=1, timeout_seconds=0.5)
