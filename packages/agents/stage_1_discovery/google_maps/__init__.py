"""Google Maps Stage 1 workflow and lazy-loaded connector/taxonomy/geography exports (sandbox-safe)."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from packages.agents.stage_1_discovery.google_maps.checkpoint import (
        GoogleMapsCheckpointManager,
        GoogleMapsCollectionSummary,
        build_google_maps_job_key,
        execute_google_maps_collection,
    )
    from packages.agents.stage_1_discovery.google_maps.connector import (
        GOOGLE_MAPS_METADATA,
        GOOGLE_MAPS_SOURCE_KEY,
        GoogleMapsConnector,
    )
    from packages.agents.stage_1_discovery.google_maps.csv_exporter import GoogleMapsCsvExporter
    from packages.agents.stage_1_discovery.google_maps.deep_extractor import (
        DeepExtractionOutcome,
        enrich_discovered_business_deep,
    )
    from packages.agents.stage_1_discovery.google_maps.deep_models import (
        BusinessDetailExtraction,
        ReviewsPageResult,
    )
    from packages.agents.stage_1_discovery.google_maps.geography import (
        STATE_BOUNDARIES,
        GeneratedGeoTile,
        StateBoundarySpec,
        generate_state_tiles,
        list_states_for_country,
        load_persisted_state_tiles,
        prepare_and_persist_state_tiles,
        resolve_state_boundary,
        subdivide_geo_tile,
        validate_state_tile_coverage,
    )
    from packages.agents.stage_1_discovery.google_maps.orchestrator import (
        CategoryExecutionOutcome,
        OrchestratedRunSummary,
        execute_category_across_tiles,
        execute_full_google_maps_pipeline,
    )
    from packages.agents.stage_1_discovery.google_maps.parser import (
        GOOGLE_MAPS_RPC_PARSER_VERSION,
        GOOGLE_MAPS_SEARCH_RPC_URL,
        GoogleMapsParseError,
        build_search_pb,
        build_search_rpc_params,
        build_search_rpc_url,
        extract_cid_and_ftid,
        parse_search_rpc_response,
        strip_google_xssi_prefix,
    )
    from packages.agents.stage_1_discovery.google_maps.playwright_client import (
        GoogleMapsPlaywrightClient,
    )
    from packages.agents.stage_1_discovery.google_maps.storage import GoogleMapsRawStore
    from packages.agents.stage_1_discovery.google_maps.taxonomy import (
        DEFAULT_TAXONOMY_CSV_PATH,
        MainCategoryExecutionGroup,
        TaxonomySearchTarget,
        TaxonomyValidationReport,
        build_category_execution_plan,
        build_localized_search_query,
        import_taxonomy_bytes,
        import_taxonomy_file,
        validate_taxonomy_csv_rows,
    )
    from packages.agents.stage_1_discovery.google_maps.workflow import (
        GOOGLE_MAPS_ACTIVITY_NAME,
        GOOGLE_MAPS_DEEP_EXTRACT_ACTIVITY_NAME,
        GOOGLE_MAPS_PLAN_ACTIVITY_NAME,
        GOOGLE_MAPS_PREPARE_TILES_ACTIVITY_NAME,
        GOOGLE_MAPS_RUN_CATEGORY_ACTIVITY_NAME,
        GOOGLE_MAPS_WORKFLOW_NAME,
        DeepBusinessExtractionInput,
        DeepBusinessExtractionOutput,
        GoogleMapsDiscoveryWorkflow,
        GoogleMapsWorkflowInput,
        GoogleMapsWorkflowOutput,
        build_google_maps_execution_plan_activity,
        google_maps_task_queue,
        prepare_google_maps_state_tiles_activity,
        run_google_maps_business_deep_extraction_activity,
        run_google_maps_category_tiles_activity,
        run_google_maps_collection_activity,
    )

_LAZY_EXPORTS: dict[str, str] = {
    "GOOGLE_MAPS_ACTIVITY_NAME": "packages.agents.stage_1_discovery.google_maps.workflow",
    "GOOGLE_MAPS_DEEP_EXTRACT_ACTIVITY_NAME": "packages.agents.stage_1_discovery.google_maps.workflow",
    "GOOGLE_MAPS_PLAN_ACTIVITY_NAME": "packages.agents.stage_1_discovery.google_maps.workflow",
    "GOOGLE_MAPS_PREPARE_TILES_ACTIVITY_NAME": "packages.agents.stage_1_discovery.google_maps.workflow",
    "GOOGLE_MAPS_RUN_CATEGORY_ACTIVITY_NAME": "packages.agents.stage_1_discovery.google_maps.workflow",
    "GOOGLE_MAPS_WORKFLOW_NAME": "packages.agents.stage_1_discovery.google_maps.workflow",
    "DeepBusinessExtractionInput": "packages.agents.stage_1_discovery.google_maps.workflow",
    "DeepBusinessExtractionOutput": "packages.agents.stage_1_discovery.google_maps.workflow",
    "GoogleMapsDiscoveryWorkflow": "packages.agents.stage_1_discovery.google_maps.workflow",
    "GoogleMapsWorkflowInput": "packages.agents.stage_1_discovery.google_maps.workflow",
    "GoogleMapsWorkflowOutput": "packages.agents.stage_1_discovery.google_maps.workflow",
    "build_google_maps_execution_plan_activity": "packages.agents.stage_1_discovery.google_maps.workflow",
    "google_maps_task_queue": "packages.agents.stage_1_discovery.google_maps.workflow",
    "prepare_google_maps_state_tiles_activity": "packages.agents.stage_1_discovery.google_maps.workflow",
    "run_google_maps_business_deep_extraction_activity": "packages.agents.stage_1_discovery.google_maps.workflow",
    "run_google_maps_category_tiles_activity": "packages.agents.stage_1_discovery.google_maps.workflow",
    "run_google_maps_collection_activity": "packages.agents.stage_1_discovery.google_maps.workflow",
    "GoogleMapsCheckpointManager": "packages.agents.stage_1_discovery.google_maps.checkpoint",
    "GoogleMapsCollectionSummary": "packages.agents.stage_1_discovery.google_maps.checkpoint",
    "build_google_maps_job_key": "packages.agents.stage_1_discovery.google_maps.checkpoint",
    "execute_google_maps_collection": "packages.agents.stage_1_discovery.google_maps.checkpoint",
    "GOOGLE_MAPS_METADATA": "packages.agents.stage_1_discovery.google_maps.connector",
    "GOOGLE_MAPS_SOURCE_KEY": "packages.agents.stage_1_discovery.google_maps.connector",
    "GoogleMapsConnector": "packages.agents.stage_1_discovery.google_maps.connector",
    "GoogleMapsCsvExporter": "packages.agents.stage_1_discovery.google_maps.csv_exporter",
    "GoogleMapsPlaywrightClient": "packages.agents.stage_1_discovery.google_maps.playwright_client",
    "DeepExtractionOutcome": "packages.agents.stage_1_discovery.google_maps.deep_extractor",
    "enrich_discovered_business_deep": "packages.agents.stage_1_discovery.google_maps.deep_extractor",
    "BusinessDetailExtraction": "packages.agents.stage_1_discovery.google_maps.deep_models",
    "ReviewsPageResult": "packages.agents.stage_1_discovery.google_maps.deep_models",
    "parse_business_detail_payload": "packages.agents.stage_1_discovery.google_maps.parser",
    "parse_reviews_page_payload": "packages.agents.stage_1_discovery.google_maps.parser",
    "STATE_BOUNDARIES": "packages.agents.stage_1_discovery.google_maps.geography",
    "GeneratedGeoTile": "packages.agents.stage_1_discovery.google_maps.geography",
    "StateBoundarySpec": "packages.agents.stage_1_discovery.google_maps.geography",
    "generate_state_tiles": "packages.agents.stage_1_discovery.google_maps.geography",
    "list_states_for_country": "packages.agents.stage_1_discovery.google_maps.geography",
    "load_persisted_state_tiles": "packages.agents.stage_1_discovery.google_maps.geography",
    "prepare_and_persist_state_tiles": "packages.agents.stage_1_discovery.google_maps.geography",
    "resolve_state_boundary": "packages.agents.stage_1_discovery.google_maps.geography",
    "subdivide_geo_tile": "packages.agents.stage_1_discovery.google_maps.geography",
    "validate_state_tile_coverage": "packages.agents.stage_1_discovery.google_maps.geography",
    "CategoryExecutionOutcome": "packages.agents.stage_1_discovery.google_maps.orchestrator",
    "OrchestratedRunSummary": "packages.agents.stage_1_discovery.google_maps.orchestrator",
    "execute_category_across_tiles": "packages.agents.stage_1_discovery.google_maps.orchestrator",
    "execute_full_google_maps_pipeline": "packages.agents.stage_1_discovery.google_maps.orchestrator",
    "GOOGLE_MAPS_RPC_PARSER_VERSION": "packages.agents.stage_1_discovery.google_maps.parser",
    "GOOGLE_MAPS_SEARCH_RPC_URL": "packages.agents.stage_1_discovery.google_maps.parser",
    "GoogleMapsParseError": "packages.agents.stage_1_discovery.google_maps.parser",
    "build_search_pb": "packages.agents.stage_1_discovery.google_maps.parser",
    "build_search_rpc_params": "packages.agents.stage_1_discovery.google_maps.parser",
    "build_search_rpc_url": "packages.agents.stage_1_discovery.google_maps.parser",
    "extract_cid_and_ftid": "packages.agents.stage_1_discovery.google_maps.parser",
    "parse_search_rpc_response": "packages.agents.stage_1_discovery.google_maps.parser",
    "strip_google_xssi_prefix": "packages.agents.stage_1_discovery.google_maps.parser",
    "GoogleMapsRawStore": "packages.agents.stage_1_discovery.google_maps.storage",
    "DEFAULT_TAXONOMY_CSV_PATH": "packages.agents.stage_1_discovery.google_maps.taxonomy",
    "MainCategoryExecutionGroup": "packages.agents.stage_1_discovery.google_maps.taxonomy",
    "TaxonomySearchTarget": "packages.agents.stage_1_discovery.google_maps.taxonomy",
    "TaxonomyValidationReport": "packages.agents.stage_1_discovery.google_maps.taxonomy",
    "build_category_execution_plan": "packages.agents.stage_1_discovery.google_maps.taxonomy",
    "build_localized_search_query": "packages.agents.stage_1_discovery.google_maps.taxonomy",
    "import_taxonomy_bytes": "packages.agents.stage_1_discovery.google_maps.taxonomy",
    "import_taxonomy_file": "packages.agents.stage_1_discovery.google_maps.taxonomy",
    "validate_taxonomy_csv_rows": "packages.agents.stage_1_discovery.google_maps.taxonomy",
}


def __getattr__(name: str) -> Any:
    """Lazy-load runtime-only Stage 1 Google Maps modules outside Temporal's workflow sandbox."""
    module_path = _LAZY_EXPORTS.get(name)
    if module_path is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module = importlib.import_module(module_path)
    value = getattr(module, name)
    globals()[name] = value
    return value


__all__ = [
    "DEFAULT_TAXONOMY_CSV_PATH",
    "GOOGLE_MAPS_ACTIVITY_NAME",
    "GOOGLE_MAPS_DEEP_EXTRACT_ACTIVITY_NAME",
    "GOOGLE_MAPS_METADATA",
    "GOOGLE_MAPS_PLAN_ACTIVITY_NAME",
    "GOOGLE_MAPS_PREPARE_TILES_ACTIVITY_NAME",
    "GOOGLE_MAPS_RPC_PARSER_VERSION",
    "GOOGLE_MAPS_RUN_CATEGORY_ACTIVITY_NAME",
    "GOOGLE_MAPS_SEARCH_RPC_URL",
    "GOOGLE_MAPS_SOURCE_KEY",
    "GOOGLE_MAPS_WORKFLOW_NAME",
    "STATE_BOUNDARIES",
    "BusinessDetailExtraction",
    "CategoryExecutionOutcome",
    "DeepBusinessExtractionInput",
    "DeepBusinessExtractionOutput",
    "DeepExtractionOutcome",
    "GeneratedGeoTile",
    "GoogleMapsCheckpointManager",
    "GoogleMapsCollectionSummary",
    "GoogleMapsConnector",
    "GoogleMapsCsvExporter",
    "GoogleMapsDiscoveryWorkflow",
    "GoogleMapsParseError",
    "GoogleMapsPlaywrightClient",
    "GoogleMapsRawStore",
    "GoogleMapsWorkflowInput",
    "GoogleMapsWorkflowOutput",
    "MainCategoryExecutionGroup",
    "OrchestratedRunSummary",
    "ReviewsPageResult",
    "StateBoundarySpec",
    "TaxonomySearchTarget",
    "TaxonomyValidationReport",
    "build_category_execution_plan",
    "build_google_maps_execution_plan_activity",
    "build_google_maps_job_key",
    "build_localized_search_query",
    "build_search_pb",
    "build_search_rpc_params",
    "build_search_rpc_url",
    "enrich_discovered_business_deep",
    "execute_category_across_tiles",
    "execute_full_google_maps_pipeline",
    "execute_google_maps_collection",
    "extract_cid_and_ftid",
    "generate_state_tiles",
    "google_maps_task_queue",
    "import_taxonomy_bytes",
    "import_taxonomy_file",
    "list_states_for_country",
    "load_persisted_state_tiles",
    "parse_business_detail_payload",
    "parse_reviews_page_payload",
    "parse_search_rpc_response",
    "prepare_and_persist_state_tiles",
    "prepare_google_maps_state_tiles_activity",
    "resolve_state_boundary",
    "run_google_maps_business_deep_extraction_activity",
    "run_google_maps_category_tiles_activity",
    "run_google_maps_collection_activity",
    "strip_google_xssi_prefix",
    "subdivide_geo_tile",
    "validate_state_tile_coverage",
    "validate_taxonomy_csv_rows",
]
