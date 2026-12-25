"""
DataExtraction — Agent 2: Geospatial & Domain Discovery Workflow
================================================================
Queue: geospatial-domain-queue
Worker: packages.temporal.workers.worker_geospatial

Orchestrates multi-channel spatial & domain discovery:
- Google Maps quadrant collection & PostgreSQL staging/locations persistence
- OpenStreetMap Overpass state extraction & PostgreSQL persistence
- Website reachability / SSL verification (with SSRF safety)
- Corporate website contact & executive leadership crawl
- Geographic standardization & coordinate/postal validation
- Best-effort Knowledge Graph observation telemetry
- Signals: pause, resume, cancel_region
- Queries: get_status
"""

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from packages.agents.stage_1_discovery.selection import (
        SUPPORTED_GEOSPATIAL_SOURCES, GEOSPATIAL_SOURCE_ALIASES,
        GEOSPATIAL_GROUP_ALIASES, resolve_geospatial_sources,
        _resolve_regions_and_states, resolve_osm_regions,
    )
    from packages.agents.stage_1_discovery.planning import build_geospatial_plan
    from packages.temporal.activities.gmaps_activities import (
        run_gmaps_collection_activity,
        run_gmaps_reviews_activity,
        run_gmaps_services_activity,
        run_gmaps_website_verification_activity,
        run_gmaps_website_crawl_activity,
    )
    from packages.temporal.activities.osm_activities import (
        run_osm_state_extraction_activity,
    )
    from packages.temporal.activities.pipeline_activities import (
        validate_geo_activity,
    )
    from packages.temporal.activities.storage_activities import (
        ingest_kg_observation_activity,
    )
    from packages.temporal.config import QUEUE_GEOSPATIAL, GEOSPATIAL_RETRY_POLICY

TASK_QUEUE = QUEUE_GEOSPATIAL

@workflow.defn(name="Agent2GeospatialWorkflow")
class Agent2GeospatialWorkflow:
    """
    Agent 2 Workflow: Geospatial & Domain Discovery.
    Orchestrates physical storefront collection, domain verification, website crawling,
    coordinate/postal validation, and optional KG observation telemetry.
    """

    def __init__(self) -> None:
        self._status: str = "INITIALIZED"
        self._paused: bool = False
        self._cancelled_regions: set[str] = set()
        self._results: Dict[str, Any] = {}

    @staticmethod
    def _safe_now() -> datetime:
        try:
            return workflow.now()
        except Exception:
            return datetime.now(timezone.utc)

    @workflow.signal
    def pause(self) -> None:
        workflow.logger.warning("[Agent 2] Pause signal received")
        self._paused = True

    @workflow.signal
    def resume(self) -> None:
        workflow.logger.info("[Agent 2] Resume signal received")
        self._paused = False

    @workflow.signal
    def cancel_region(self, region: str) -> None:
        workflow.logger.warning("[Agent 2] Cancel region signal received: %s", region)
        self._cancelled_regions.add(region.upper())

    @workflow.query
    def get_status(self) -> Dict[str, Any]:
        return {
            "agent": "Agent 2 - Geospatial & Domain Discovery",
            "workflow_id": workflow.info().workflow_id,
            "status": self._status,
            "paused": self._paused,
            "cancelled_regions": list(self._cancelled_regions),
            "results": self._results,
        }

    @workflow.run
    async def run(self, config: dict = None) -> dict:
        config = config or {}
        started_at = self._safe_now()
        self._status = "RUNNING"
        wf_id = workflow.info().workflow_id
        workflow.logger.info("[Agent 2] Geospatial Discovery started on queue: %s", TASK_QUEUE)

        geo_defaults = config.get("geospatial_defaults") or {}
        configured_sources = geo_defaults.get("enabled_sources")
        active_sources = resolve_geospatial_sources(
            config.get("sources"),
            all_supported=SUPPORTED_GEOSPATIAL_SOURCES,
            configured_defaults=configured_sources,
            strict=bool(config.get("scope_id")),
        )

        active_regions, active_states = _resolve_regions_and_states(
            config, geo_defaults, self._cancelled_regions
        )
        osm_regions = resolve_osm_regions(
            config, geo_defaults, self._cancelled_regions, active_regions=active_regions
        )

        run_gmaps = ("google_maps" in active_sources) and bool(active_regions)
        run_osm = ("openstreetmap" in active_sources) and bool(osm_regions)

        if not run_gmaps and not run_osm:
            self._status = "SKIPPED"
            return {
                "status": "SKIPPED",
                "reason": "No geospatial sources or regions selected",
                "sources": active_sources,
                "regions_processed": 0,
                "states_processed": 0,
                "spatial_standardized": 0,
                "postgres_inserted": 0,
                "osm_extracted": 0,
                "websites_verified": 0,
                "contacts_found": 0,
                "geo_validated": 0,
                "duration_seconds": 0.0,
                "results": {},
            }

        plan = build_geospatial_plan(
            config, geo_defaults, active_regions, osm_regions, run_gmaps, run_osm,
        )
        tile_config = plan.tile_config
        osm_config = plan.osm_config
        gmaps_categories = plan.gmaps_categories

        await workflow.wait_condition(lambda: not self._paused)

        # ── Step 1: Parallel Collection (GMaps + OSM) ─────────────────────────
        gmaps_tasks = []
        gmaps_regions_dispatched = active_regions if run_gmaps else []
        for reg in gmaps_regions_dispatched:
            for category in gmaps_categories:
                gmaps_tasks.append(
                    workflow.execute_activity(
                        run_gmaps_collection_activity,
                        args=[reg, category, {**tile_config, "run_id": f"{config['scope_id']}-gmaps-{len(gmaps_tasks)}"}] if config.get("scope_id") else [reg, category, tile_config],
                        task_queue=TASK_QUEUE,
                        start_to_close_timeout=timedelta(hours=2),
                        heartbeat_timeout=timedelta(minutes=5),
                        retry_policy=GEOSPATIAL_RETRY_POLICY,
                    )
                )

        osm_tasks = []
        osm_states_dispatched = osm_regions if run_osm else []
        for st in osm_states_dispatched:
            osm_tasks.append(
                workflow.execute_activity(
                    run_osm_state_extraction_activity,
                    args=[st, osm_config],
                    task_queue=TASK_QUEUE,
                    start_to_close_timeout=timedelta(hours=2),
                    heartbeat_timeout=timedelta(minutes=5),
                    retry_policy=GEOSPATIAL_RETRY_POLICY,
                )
            )

        workflow.logger.info(
            "[Agent 2] Executing GMaps (%d regions) & OSM (%d states) in parallel",
            len(gmaps_regions_dispatched),
            len(osm_states_dispatched),
        )

        all_results = await asyncio.gather(*gmaps_tasks, *osm_tasks, return_exceptions=True)
        gmaps_out = all_results[: len(gmaps_tasks)]
        osm_out = all_results[len(gmaps_tasks) :]

        self._results["gmaps"] = [
            r if not isinstance(r, Exception) else {"status": "FAILED", "error": str(r)}
            for r in gmaps_out
        ]
        self._results["osm"] = [
            r if not isinstance(r, Exception) else {"status": "FAILED", "error": str(r)}
            for r in osm_out
        ]

        # ── Step 2: Google Maps Services Extraction (Reviews Module Removed) ─
        await workflow.wait_condition(lambda: not self._paused)
        if run_gmaps and not config.get("scope_id") and not config.get("skip_reviews_extraction", True):
            reviews_limit = int(config.get("reviews_place_limit") or 50)
            max_rev = config.get("max_reviews_per_place")
            try:
                rev_res = await workflow.execute_activity(
                    run_gmaps_reviews_activity,
                    args=[wf_id, reviews_limit, max_rev],
                    task_queue=TASK_QUEUE,
                    start_to_close_timeout=timedelta(hours=2),
                    heartbeat_timeout=timedelta(minutes=5),
                    retry_policy=GEOSPATIAL_RETRY_POLICY,
                )
                self._results["reviews"] = rev_res
            except Exception as exc:
                self._results["reviews"] = {"status": "FAILED", "error": str(exc), "reviews_saved": 0}

        if run_gmaps and not config.get("scope_id") and not config.get("skip_services_extraction", False):
            services_limit = int(config.get("services_place_limit") or 100)
            try:
                svc_res = await workflow.execute_activity(
                    run_gmaps_services_activity,
                    args=[wf_id, services_limit],
                    task_queue=TASK_QUEUE,
                    start_to_close_timeout=timedelta(hours=1),
                    heartbeat_timeout=timedelta(minutes=5),
                    retry_policy=GEOSPATIAL_RETRY_POLICY,
                )
                self._results["services"] = svc_res
            except Exception as exc:
                self._results["services"] = {"status": "FAILED", "error": str(exc), "services_saved": 0}

        # ── Step 2b: Domain Verification & Website Contact Crawl (Optional/Explicit) ────
        if not config.get("scope_id") and not config.get("skip_website_enrichment", False):
            verify_limit = int(
                config.get("website_verification_limit")
                or geo_defaults.get("website_verification_limit", 50)
            )
            raw_data_count = config.get("data_count")
            if raw_data_count is not None:
                try:
                    verify_limit = max(1, min(verify_limit, int(raw_data_count)))
                except (TypeError, ValueError):
                    pass

            try:
                ver_res = await workflow.execute_activity(
                    run_gmaps_website_verification_activity,
                    args=[wf_id, verify_limit],
                    task_queue=TASK_QUEUE,
                    start_to_close_timeout=timedelta(minutes=30),
                    heartbeat_timeout=timedelta(minutes=5),
                    retry_policy=GEOSPATIAL_RETRY_POLICY,
                )
                self._results["website_verification"] = ver_res
            except Exception as exc:
                self._results["website_verification"] = {"status": "FAILED", "error": str(exc)}

            crawl_limit = int(
                config.get("website_crawl_limit")
                or geo_defaults.get("website_crawl_limit", 25)
            )
            if raw_data_count is not None:
                try:
                    crawl_limit = max(1, min(crawl_limit, int(raw_data_count)))
                except (TypeError, ValueError):
                    pass

            try:
                crawl_res = await workflow.execute_activity(
                    run_gmaps_website_crawl_activity,
                    args=[wf_id, crawl_limit],
                    task_queue=TASK_QUEUE,
                    start_to_close_timeout=timedelta(minutes=30),
                    heartbeat_timeout=timedelta(minutes=5),
                    retry_policy=GEOSPATIAL_RETRY_POLICY,
                )
                self._results["website_crawl"] = crawl_res
            except Exception as exc:
                self._results["website_crawl"] = {"status": "FAILED", "error": str(exc)}

        # ── Step 3: Geographic Standardization & Validation ───────────────────
        await workflow.wait_condition(lambda: not self._paused)
        geo_validation_table = config.get("target_table", "staging_dataextraction.staging_companies")
        geo_batch_limit = int(
            config.get("geo_batch_limit")
            or geo_defaults.get("geo_validation_limit", 10000)
        )
        if config.get("scope_id"):
            self._results["geo_validation"] = {"status": "SKIPPED", "reason": "Scoped geo validation not yet enabled"}
        else:
            try:
                geo_res = await workflow.execute_activity(
                    validate_geo_activity,
                    args=[geo_validation_table, geo_batch_limit, ["GOOGLE_MAPS", "OPENSTREETMAP"]],
                    task_queue=TASK_QUEUE,
                    start_to_close_timeout=timedelta(hours=1),
                    retry_policy=GEOSPATIAL_RETRY_POLICY,
                )
                if isinstance(geo_res, dict) and str(geo_res.get("status", "")).upper() == "FAILED":
                    self._results["geo_validation"] = geo_res
                else:
                    self._results["geo_validation"] = {"status": "SUCCESS", **(geo_res if isinstance(geo_res, dict) else {})}
            except Exception as exc:
                self._results["geo_validation"] = {"status": "FAILED", "error": str(exc)}

        # ── Compute Telemetry Metrics ─────────────────────────────────────────
        gmaps_inserted = sum(
            int(r.get("postgres_inserted", 0) or 0)
            for r in self._results["gmaps"]
            if isinstance(r, dict)
        )
        osm_extracted = sum(
            int(r.get("extracted", 0) or 0)
            for r in self._results["osm"]
            if isinstance(r, dict)
        )
        osm_inserted = sum(
            int(r.get("postgres_inserted", 0) or 0)
            for r in self._results["osm"]
            if isinstance(r, dict)
        )
        locations_upserted = sum(
            int(r.get("locations_upserted", 0) or 0)
            for r in (self._results["gmaps"] + self._results["osm"])
            if isinstance(r, dict)
        )
        total_inserted = gmaps_inserted + osm_inserted
        reviews_saved = int((self._results.get("reviews") or {}).get("reviews_saved", 0) or 0)
        reviews_analyzed = int((self._results.get("reviews") or {}).get("reviews_analyzed", 0) or 0)
        services_saved = int((self._results.get("services") or {}).get("services_saved", 0) or 0)
        websites_verified = int((self._results.get("website_verification") or {}).get("verified", 0) or 0)
        contacts_found = int((self._results.get("website_crawl") or {}).get("contacts_found", 0) or 0)
        geo_validated = int((self._results.get("geo_validation") or {}).get("validated", 0) or 0)

        # ── Step 4: Best-Effort KG Observation Recording ──────────────────────
        kg_enabled = bool(geo_defaults.get("kg_observation_enabled", True))
        if kg_enabled and not bool(config.get("dry_run", False)) and total_inserted > 0:
            try:
                kg_res = await workflow.execute_activity(
                    ingest_kg_observation_activity,
                    args=[{
                        "source_name": "GEOSPATIAL_AGENT_2",
                        "source_record_id": wf_id,
                        "entity_id": wf_id,
                        "raw_payload": {
                            "workflow_id": wf_id,
                            "sources": active_sources,
                            "gmaps_inserted": gmaps_inserted,
                            "osm_extracted": osm_extracted,
                            "osm_inserted": osm_inserted,
                            "locations_upserted": locations_upserted,
                            "reviews_saved": reviews_saved,
                            "reviews_analyzed": reviews_analyzed,
                            "services_saved": services_saved,
                            "geo_validated": geo_validated,
                        },
                    }],
                    task_queue=TASK_QUEUE,
                    start_to_close_timeout=timedelta(minutes=2),
                    retry_policy=RetryPolicy(maximum_attempts=1),
                )
                self._results["kg_observation"] = {"status": "SUCCESS", **(kg_res if isinstance(kg_res, dict) else {})}
            except Exception as kg_exc:
                workflow.logger.warning("[Agent 2] KG observation skipped/unavailable: %s", kg_exc)
                self._results["kg_observation"] = {"status": "SKIPPED_STORAGE_UNAVAILABLE", "error": str(kg_exc)}

        # ── Honest Final Status ───────────────────────────────────────────────
        collection_results = self._results["gmaps"] + self._results["osm"]
        executed_collection = [
            r for r in collection_results
            if isinstance(r, dict) and str(r.get("status", "")).upper() != "SKIPPED"
        ]
        failed_collection = [
            r for r in executed_collection
            if str(r.get("status", "")).upper() in ("FAILED", "ERROR")
        ]
        geo_failed = str((self._results.get("geo_validation") or {}).get("status", "")).upper() == "FAILED"
        reviews_failed = str((self._results.get("reviews") or {}).get("status", "")).upper() == "FAILED"
        services_failed = str((self._results.get("services") or {}).get("status", "")).upper() == "FAILED"

        if executed_collection and len(failed_collection) == len(executed_collection) and total_inserted == 0:
            self._status = "FAILED"
        elif not executed_collection:
            self._status = "SKIPPED"
        elif failed_collection or geo_failed or reviews_failed or services_failed or any(
            str(r.get("status", "")).upper() not in ("SUCCESS", "COMPLETED") for r in executed_collection
        ):
            self._status = "COMPLETED_WITH_ERRORS"
        else:
            self._status = "COMPLETED"

        duration_seconds = round(max((self._safe_now() - started_at).total_seconds(), 0.0), 2)

        return {
            "status": self._status,
            "sources": active_sources,
            "regions_processed": len(gmaps_regions_dispatched),
            "states_processed": len(osm_states_dispatched),
            "gmaps_inserted": gmaps_inserted,
            "osm_extracted": osm_extracted,
            "osm_inserted": osm_inserted,
            "postgres_inserted": total_inserted,
            "locations_upserted": locations_upserted,
            "reviews_saved": reviews_saved,
            "reviews_analyzed": reviews_analyzed,
            "services_saved": services_saved,
            "websites_verified": websites_verified,
            "contacts_found": contacts_found,
            "geo_validated": geo_validated,
            "spatial_standardized": total_inserted,
            "duration_seconds": duration_seconds,
            "results": self._results,
        }
