"""Deterministic Temporal workflow contracts, policies, and workflow definitions.

Note: Intentionally avoids importing non-deterministic worker/activity/DB runtime modules
here so workflow code remains pure inside Temporal's SandboxedWorkflowRunner.
"""

from packages.workflows.contracts import (
    ALL_STAGE_NAMES,
    MasterPipelineInput,
    MasterPipelineResult,
    StageExecutionInput,
    StageExecutionResult,
    StageName,
    freshness_task_queue,
    master_task_queue,
    normalize_queue_prefix,
    stage_task_queue,
)
from packages.workflows.logging import log_workflow_event
from packages.workflows.master_workflow import MasterPipelineWorkflow
from packages.workflows.policies import (
    DEFAULT_STAGE_TIMEOUT,
    NON_RETRYABLE_ERROR_TYPES,
    StageTimeoutPolicy,
    build_child_workflow_retry_policy,
    build_stage_retry_policy,
    get_stage_timeout_policy,
)
from packages.workflows.stage_1_discovery import Stage1DiscoveryWorkflow
from packages.workflows.stage_2_enrichment import Stage2EnrichmentWorkflow
from packages.workflows.stage_3_resolution import Stage3ResolutionWorkflow
from packages.workflows.stage_4_contacts import Stage4ContactsWorkflow
from packages.workflows.stage_5_validation import Stage5ValidationWorkflow
from packages.workflows.stage_6_publication import Stage6PublicationWorkflow
from packages.workflows.stage_7_serving import Stage7ServingWorkflow

ALL_STAGE_WORKFLOWS: tuple[type, ...] = (
    Stage1DiscoveryWorkflow,
    Stage2EnrichmentWorkflow,
    Stage3ResolutionWorkflow,
    Stage4ContactsWorkflow,
    Stage5ValidationWorkflow,
    Stage6PublicationWorkflow,
    Stage7ServingWorkflow,
)

__all__ = [
    "ALL_STAGE_NAMES",
    "ALL_STAGE_WORKFLOWS",
    "DEFAULT_STAGE_TIMEOUT",
    "MasterPipelineInput",
    "MasterPipelineResult",
    "MasterPipelineWorkflow",
    "NON_RETRYABLE_ERROR_TYPES",
    "Stage1DiscoveryWorkflow",
    "Stage2EnrichmentWorkflow",
    "Stage3ResolutionWorkflow",
    "Stage4ContactsWorkflow",
    "Stage5ValidationWorkflow",
    "Stage6PublicationWorkflow",
    "Stage7ServingWorkflow",
    "StageExecutionInput",
    "StageExecutionResult",
    "StageName",
    "StageTimeoutPolicy",
    "build_child_workflow_retry_policy",
    "build_stage_retry_policy",
    "freshness_task_queue",
    "get_stage_timeout_policy",
    "log_workflow_event",
    "master_task_queue",
    "normalize_queue_prefix",
    "stage_task_queue",
]
