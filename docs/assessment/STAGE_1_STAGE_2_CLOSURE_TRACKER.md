# Stage 1 & Stage 2 Closure Tracker (Single Source of Truth)

- **Repository:** `D:\Data Scraping Project POC\DataExtraction`
- **Branch:** `feature/data`
- **Baseline:** `0e4353c`
- **Reference (read-only):** `D:\Roshan\data-extraction-dev-roshan\data-extraction-dev-roshan`
- **Statuses:** `NOT STARTED` | `IN PROGRESS` | `VERIFIED` | `BLOCKED` | `NOT APPLICABLE`

---

## Work Package 1 — Stage 1 Backend & Connectors

| ID | Requirement | Existing Implementation | Runtime Consumer | Gap / Defect | Status | Evidence / Notes |
|---|---|---|---|---|---|---|
| WP1-01 | `OpenDataIngestionWorkflow` registration or retirement | `packages/temporal/workflows/open_data_ingestion_workflow.py` | `worker_registry.py` | Registered workflow + all 8 `open_data_activities` | `VERIFIED` | Unit test pass; live run pending |
| WP1-02 | `federal_postgres_writer.py` canonical schema migration | `packages/scrapers/us_enrichment/storage/federal_postgres_writer.py` | `us_enrichment` | Routed through `upsert_staging_record()` with savepoints | `VERIFIED` | Zero `INSERT INTO businesses/people` |
| WP1-03 | Irregular polygon clipping & US/MX coverage | `gmaps_scraper/geo/boundaries.py` | `validate_tile_coverage()` | Ported `IRREGULAR_STATE_POLYGONS` (TX/CA/FL/AK/MI/BCN/YUC), ray-casting & `validate_tile_coverage()` (pure Python WGS84) | `VERIFIED` | Unit test pass (Austin TX, CA ocean, MX BCN, full coverage ratio 1.0) |
| WP1-04 | `SEC full` ingestion fixes | `packages/scrapers/federal/fetch_sec_edgar.py` | `worker_registry` | Wired `form_types` filter, removed nonexistent `data.get("officers")`, added honest `unavailable_fields` & `matched_forms` | `VERIFIED` | Unit test pass |
| WP1-05 | `OpenDirs` connector fixes | `packages/scrapers/us_enrichment/connectors/opendirectories_client.py` | `us_enrichment` | Replaced hardcoded URL w/ `OPENDIRECTORIES_BASE_URL` + SSRF + `directory` filter + pagination | `VERIFIED` | Unit test pass |
| WP1-06 | `openFDA` state filter fix | `us_enrichment/connectors/openfda_client.py` | `us_enrichment` | Fixed `establishment_type` -> `registration.state_code` | `VERIFIED` | Commit `b344cd0`, unit test pass |
| WP1-07 | `USGS` city mapping fix | `us_enrichment/connectors/usgs_client.py` | `us_enrichment` | Fixed `siteProperty[0]` -> `cityName`/`city` | `VERIFIED` | Commit `b344cd0`, unit test pass |
| WP1-08 | `FDIC` `+` phone & `limit` + `NCUA` tag | `federal/fetch_fdic.py`, `fdic_scraper.py` | `worker_registry` | All 3 fixed | `VERIFIED` | Commits `65fb9a1`, `595c1d7`, unit test pass |
| WP1-09 | `S1-01` 2027–2028 + `DEFAULT` partitions | `migrations/027_partition_lifecycle_2027.sql`, `partition_manager.py`, `config/schedules.yaml` | `Agent6SearchSyncWorkflow` | Live `:5432` apply awaiting owner approval | `BLOCKED` | Verified in isolated PG 16 (`dbbb996`); **urgent pre-2027-01-01** |
| WP1-10 | `S1-02` Remove synthetic data generators | 7 MX connectors, `mdm_golden_record_service.py`, `person_enrichment.py` | Active runtime | Historical live DB rows need read-only audit | `VERIFIED` | Commit `7c57545`; live DB cleanup separate approval |
| WP1-11 | `S1-03` Security/governance defects | `fetch_sam_gov.py`, `deep_place_writer.py`, `reviews/scraper.py`, `discovery_router.py`, `compliance_manager.py`, `log_redaction.py` | Active runtime | Fixed & unit-tested | `VERIFIED` | Commits `da33ba9`, `65fb9a1` |

## Work Package 2 — Stage 1 Admin Portal

| ID | Requirement | Existing Implementation | Runtime Consumer | Gap / Defect | Status | Evidence / Notes |
|---|---|---|---|---|---|---|
| WP2-01 | `CommandHeader` API contract match | `orchestration_router.py` & `pipeline-panel.tsx` | Admin Portal `/orchestration` | Added nested `HeaderStatusResponse` fields (kept flat backward-compat keys); fixed fake `"ONLINE"` error fallback to `"OFFLINE"`/`connected: false` | `VERIFIED` | Unit test pass |
| WP2-02 | Five zero-prop panels in `orchestration-command-center.tsx` | `apps/admin-portal` | Admin Portal | Rendered with zero props | `NOT STARTED` | Audit & wire or cleanly remove fake toasts |
| WP2-03 | Source Registry UI & API connectivity | `packages/infrastructure/source_registry.py` | Admin Portal | Missing UI view | `NOT STARTED` | Check existing `/api/extraction` routes |

## Work Package 3 — Local Infrastructure

| ID | Requirement | Existing Implementation | Runtime Consumer | Gap / Defect | Status | Evidence / Notes |
|---|---|---|---|---|---|---|
| WP3-01 | Docker Compose validity (`postgres`, `minio`, `ollama`, `temporal`, `searxng`) | `infra/docker-compose.yml`, `infra/searxng/settings.yml` | All local workers | Validated (`COMPOSE_EXIT=0` w/ required `POSTGRES_PASSWORD` & `SEARXNG_SECRET`) | `VERIFIED` | `postgres` (:5434) & `temporal` (:7233) running healthy |
| WP3-02 | Live `:5432` migrations `027`, `028`, `029` | `docs/database/LIVE_MIGRATION_PLAN_027_028_029.md` | Live PG `:5432` | Explicitly requires owner approval | `BLOCKED` | Verified idempotent in isolated PG 16 |
| WP3-03 | Local MinIO / SearXNG / Ollama live startup | `infra/docker-compose.yml` | Stage 1 S3 & Stage 2 | Containers not currently started | `NOT STARTED` | Check env vars & startup safety |

## Work Package 4 — Stage 2 Runtime Integration

| ID | Requirement | Existing Implementation | Runtime Consumer | Gap / Defect | Status | Evidence / Notes |
|---|---|---|---|---|---|---|
| WP4-01 | `SearXNGClient` + `query_generator.py` + `WebsiteDiscoverer` | `searxng_client.py`, `query_generator.py`, `discovery.py` | `build_default_website_discoverer()` | Verify all callers use factory | `VERIFIED` | Commits `9ffbc2c`, `b344cd0`, `0e4353c` |
| WP4-02 | All 7 critical Stage 2 defects (`PageResponse`, `ContactExtractor`, SSRF, random review fallback, streaming, `get_robots()`) | `website_intelligence_activities.py`, `deep_intelligence.py`, `crawler.py`, `extractor.py`, `discovery.py` | Agent 8 | All 7 resolved & tested | `VERIFIED` | Commits `9ffbc2c`, `595c1d7` |
| WP4-03 | `OllamaClient.generate_structured(..., response_model=...)` | `packages/infrastructure/ollama_client.py` | Enrichment consumers | Optional Pydantic JSON Schema integrated | `VERIFIED` | Commit `595c1d7`; live Ollama probe pending |
| WP4-04 | NAICS-2022 `industry_taxonomy.py` & `confidence.py` | `packages/enrichment/{industry_taxonomy,confidence}.py` | Agent 8 `run_website_crawl_and_enrichment_activity` | Wired; persists `resolved_industry`, tracks `taxonomy_classified` & `last_overall_confidence` | `VERIFIED` | Commit `0e4353c` |

## Work Package 5 — Stage 1 Behavioral Verification

| ID | Requirement | Existing Implementation | Runtime Consumer | Gap / Defect | Status | Evidence / Notes |
|---|---|---|---|---|---|---|
| WP5-01 | GMaps strict RPC parser, halt-on-block, rotation removal | `gmaps_scraper/{search,http,config,orchestrator}.py` | `PipelineOrchestrator` | Wired & tested | `VERIFIED` | Commits `ee2eeca`, `ad38380`, `9ffbc2c`, `595c1d7` |
| WP5-02 | GMaps `GoogleMapsRawStore` raw-first JSONL before parse | `gmaps_scraper/raw_store.py` | `PipelineOrchestrator` | Wired strictly before `parse_search_rpc_strict()` | `VERIFIED` | Commit `0e4353c` |
| WP5-03 | GMaps P0 ledger & `reserve_business_idempotent()` | `migrations/028`, `p0_ledger.py` | `PipelineOrchestrator` | Verified in isolated PG 16 | `VERIFIED` | Commits `d3fa63a`, `ad38380`, `65fb9a1`, `b344cd0`, `0e4353c` |
| WP5-04 | Temporal `GMAPS_RETRY` `non_retryable_error_types`, `DLQReplayWorkflow`, `staging_writer` dedup | `gmaps_extraction_workflow.py`, `dlq_replay_workflow.py`, `storage_activities.py`, `staging_writer.py`, `dead_letter_queue.py` | Temporal workers | Fixed & tested | `VERIFIED` | Commits `ee2eeca`, `65fb9a1`, `9ffbc2c` |

## Work Package 6 — Broader Test Suite & E2E Acceptance

| ID | Requirement | Status | Evidence / Notes |
|---|---|---|---|
| WP6-01 | Run broader `tests/unit/`, `tests/architecture/`, `tests/integration/`, `tests/security/` | `IN PROGRESS` | Execute and triage any genuine failures |
| WP6-02 | Live Stage 1 → SearXNG → Crawl → Ollama → Stage 3 E2E | `BLOCKED` | Requires live SearXNG + Ollama + MinIO startup & `SEARXNG_SECRET` |
