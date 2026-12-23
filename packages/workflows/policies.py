"""Declarative Temporal retry policies and timeout specifications per stage."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

from temporalio.common import RetryPolicy

from packages.workflows.contracts import StageName

NON_RETRYABLE_ERROR_TYPES: tuple[str, ...] = (
    "ValidationError",
    "SourcePolicyError",
    "ConfigurationError",
    "SuppressionError",
    "BlockedAccessError",
    "SSRFSecurityError",
    "ValueError",
)


@dataclass(frozen=True)
class StageTimeoutPolicy:
    """Bounded activity and workflow timeouts for a pipeline stage."""

    start_to_close_timeout: timedelta
    schedule_to_close_timeout: timedelta
    heartbeat_timeout: timedelta
    workflow_execution_timeout: timedelta


DEFAULT_STAGE_TIMEOUT = StageTimeoutPolicy(
    start_to_close_timeout=timedelta(minutes=5),
    schedule_to_close_timeout=timedelta(minutes=15),
    heartbeat_timeout=timedelta(seconds=30),
    workflow_execution_timeout=timedelta(minutes=30),
)

_STAGE_TIMEOUTS: dict[str, StageTimeoutPolicy] = {
    StageName.STAGE_1_DISCOVERY.value: StageTimeoutPolicy(
        start_to_close_timeout=timedelta(minutes=10),
        schedule_to_close_timeout=timedelta(minutes=30),
        heartbeat_timeout=timedelta(seconds=30),
        workflow_execution_timeout=timedelta(hours=1),
    ),
    StageName.STAGE_2_ENRICHMENT.value: StageTimeoutPolicy(
        start_to_close_timeout=timedelta(minutes=90),
        schedule_to_close_timeout=timedelta(minutes=120),
        heartbeat_timeout=timedelta(seconds=120),
        workflow_execution_timeout=timedelta(hours=3),
    ),
    StageName.STAGE_3_RESOLUTION.value: StageTimeoutPolicy(
        start_to_close_timeout=timedelta(minutes=10),
        schedule_to_close_timeout=timedelta(minutes=25),
        heartbeat_timeout=timedelta(seconds=45),
        workflow_execution_timeout=timedelta(hours=1),
    ),
    StageName.STAGE_4_CONTACTS.value: DEFAULT_STAGE_TIMEOUT,
    StageName.STAGE_5_VALIDATION.value: DEFAULT_STAGE_TIMEOUT,
    StageName.STAGE_6_PUBLICATION.value: StageTimeoutPolicy(
        start_to_close_timeout=timedelta(minutes=10),
        schedule_to_close_timeout=timedelta(minutes=25),
        heartbeat_timeout=timedelta(seconds=30),
        workflow_execution_timeout=timedelta(hours=1),
    ),
    StageName.STAGE_7_SERVING.value: DEFAULT_STAGE_TIMEOUT,
}


def get_stage_timeout_policy(stage: str) -> StageTimeoutPolicy:
    """Return bounded timeouts for the given stage name."""
    return _STAGE_TIMEOUTS.get(stage, DEFAULT_STAGE_TIMEOUT)


def build_stage_retry_policy(
    *,
    max_attempts: int = 3,
    initial_seconds: float = 1.0,
    max_seconds: float = 30.0,
    backoff_coefficient: float = 2.0,
) -> RetryPolicy:
    """Build a bounded Temporal RetryPolicy excluding permanent business/security errors."""
    return RetryPolicy(
        initial_interval=timedelta(seconds=initial_seconds),
        backoff_coefficient=backoff_coefficient,
        maximum_interval=timedelta(seconds=max_seconds),
        maximum_attempts=max_attempts,
        non_retryable_error_types=list(NON_RETRYABLE_ERROR_TYPES),
    )


def build_child_workflow_retry_policy(*, max_attempts: int = 2) -> RetryPolicy:
    """Build retry policy applied by MasterPipelineWorkflow when invoking child stages."""
    return RetryPolicy(
        initial_interval=timedelta(seconds=2),
        backoff_coefficient=2.0,
        maximum_interval=timedelta(seconds=30),
        maximum_attempts=max_attempts,
        non_retryable_error_types=list(NON_RETRYABLE_ERROR_TYPES),
    )
