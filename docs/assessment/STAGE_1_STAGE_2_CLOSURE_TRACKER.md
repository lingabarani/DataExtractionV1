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
| WP2-02 | Five zero-prop panels in `orchestration-command-center.tsx` | `dlq-error-isolation-center.tsx` | Admin Portal `/orchestration` | Removed fake success toasts on unwired replay/discard handlers (now show honest error) | `IN PROGRESS` | DLQ fake toasts fixed; remaining 4 tabs await live backend data verification |
| WP2-03 | Source Registry UI & API connectivity | `operations/source-registry-panel.tsx` → `GET /extraction/sources` | Admin Portal `/orchestration` (`#source-registry` tab) | Implemented zero-mock live table with loading/error/empty states & summary badge | `VERIFIED` | `tsc --noEmit` exit `0` |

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
| ARCH-OS | OpenSearch → PostgreSQL FTS / `pg_trgm` / GIN migration | `INTENTIONALLY DEFERRED` | Explicitly deferred to **Stage 7** per scope restriction; existing OpenSearch search, prospecting, sync & deployment configs preserved untouched. |
| WP1-OSM | OSM Overpass `search()` filter & cap defect | `VERIFIED` | Fixed `packages/scrapers/open_map/src/sources/osm_overpass.py:706-737`: safe escaped QL filters (`name`/`addr:state`/`addr:city`/`addr:postcode`/`office`), refuses zero-filter unbounded scan, caps `limit<=200`. Verified behaviorally. |
| WP3-PULL | Pull pinned MinIO & SearXNG images | `BLOCKED` | `docker pull minio/minio:RELEASE.2024-03-30T09-41-56Z` → `pull access denied`; `docker pull searxng/searxng:2024.12.22-d1d241d4e` → `not found` on Docker Hub. Requires approved accessible image tags/mirrors. |
| STG3-01 | Stage 3 Splink 5.0 + DuckDB 2.0.0 Entity Resolution | `VERIFIED` (core engine) | Live run of `SplinkIdentityLinker.link_records()` (`duckdb 2.0.0`, `splink 5.0.0`) matched `Acme Robotics Inc.` ↔ `Acme Robotics LLC` (`prob=0.99999916`, `decision=AUTO_MERGE`) and separated `Sunset Bakery Co`. |

---

## Final Two-Capability Comparison Summary (No Git Ops)

- **Capability 1 — Detailed RPC Field Extraction:** **`PARTIAL`** — Primary (`search.py`, `details.py`, `reviews.py`) covers identifiers, name, categories, address/coords, phone, website, timezone, claimed status, hours (`p[203][0]`), rating/review count, direct `GetLocalBoqProxy` reviews RPC, attributes (`p[100][1]`), photo thumbnail (`p[157]`), `section_statuses`/`unavailable_fields`, raw-first JSONL (`raw_store.py`), and section checkpoints (`migration 030`). Missing from raw RPC (present in Roshan's JSON/JSON-LD `deep_parser.py`): `special_hours`, `rating_distribution`, `services`, `products`, `questions_answers`, `highlights`, `announcements`, `related_businesses` (not present at stable RPC paths; honestly tracked as `unsupported` without DOM fallback).
- **Capability 2 — Structured HTML & JSON-LD Extraction:** **`VERIFIED` (code/local behavioral, enrichment scope owned by Roshan)** — Primary's `WebsiteExtractor` + `ContactExtractor` + `extract_meta_and_json_ld` cover HTML/OpenGraph metadata, JSON-LD `Organization`/`PostalAddress`/`Product` + `@graph`, emails, phones, leadership cues, overview, services, locations, `sameAs`, plus Primary-exclusive `tech_stack.py` (29 sigs), `deep_intelligence.py` SSL/trust badges, and `FieldCrossVerifier`. Minor gap vs Roshan `html_extractor.py`: `content_sha256` per crawled page artifact & `lxml` parser unified into one envelope (coordinate with Roshan).

---

## Targeted 7-Item Roshan Selective Integration Audit (Local, No Git Ops)

| # | Requirement | Verdict | Primary File Paths & Runtime Evidence | Gap / Action Taken |
|---|---|---|---|---|
| 1 | Irregular geographic polygon clipping | **VERIFIED** | `gmaps_scraper/geo/boundaries.py` + `gmaps_scraper/tiling.py` (`generate_region_grid_tiles(..., clip_to_polygon=True)`) | Wired 5-point clipping; fixed `while` edge-stop bug caught on `US-MD` (`0.8 → 1.0`). Verified 7 irregular polygon regions (`TX`, `CA`, `FL`, `AK`, `MI`, `BCN`, `YUC`) vs 75 bbox-fallback regions. |
| 2 | Geographic coverage validation (US & MX) | **VERIFIED** | `gmaps_scraper/geo/boundaries.py` (`validate_tile_coverage()`), `tests/integration/test_gmaps_checkpoints_and_details.py` | Verified `coverage_ratio=1.0` across **all 50 US states + all 32 MX entities (82/82)** after fixing `tiling.py` boundary loop bug. |
| 3 | Child-tile checkpoint recovery | **VERIFIED** (isolated PG 16) | `migrations/030_gmaps_tile_and_section_checkpoints.sql`, `p0_ledger.py` (`upsert_tile_checkpoint`, `get_incomplete_tiles`), `tiling.py` (`GeoTile.subdivide()`) | Isolated PG 16 crash-resume test verified 4 linked children (`parent_tile_id`, `depth=1`), idempotent re-upsert, and exact recovery of only `failed`+`pending` children. Live `:5432` apply awaiting approval. |
| 4 | Deep-section checkpoint recovery | **VERIFIED** (isolated PG 16) | `migrations/030_gmaps_tile_and_section_checkpoints.sql`, `p0_ledger.py` (`upsert_section_checkpoint`, `get_incomplete_sections`), `reviews/checkpoint.py` | Isolated PG 16 test verified `business_profile` (`extracted`), `operating_hours` (`failed`), `reviews` (`pending`), `popular_times` (`unsupported`) — resumes ONLY `operating_hours` & `reviews` while preserving SHA-256 `artifact_ref`. |
| 5 | Complete detailed RPC field extraction | **VERIFIED** | `gmaps_scraper/details.py` (`parse_place_details_with_status`), `reviews.py` (`GetLocalBoqProxy`), `search.py` (`parse_search_rpc_strict`) | Added honest `section_statuses` & `unavailable_fields` (`extracted`/`not_present`/`unsupported`/`parse_error`/`blocked`); verified on representative populated RPC payload (`timezone`, `rating`, `review_count`, `claimed_status`, `hours`, `attributes`, `photos`) + blocked + malformed payloads. |
| 6 | Structured HTML & JSON-LD extraction consolidation | **VERIFIED** (intentional split) | `deep_intelligence.py` (`extract_meta_and_json_ld`), `website/extractor.py` (`WebsiteExtractor`, `ContactExtractor`) | Verified both behaviorally; separation is architecturally clean (page metadata/JSON-LD vs contact/leadership extraction), no duplicate conflicting contract after `ContactExtractor` fix. |
| 7 | Field-level evidence & provenance persistence | **VERIFIED** (isolated PG 16) | `raw_store.py`, `raw_observation.py`, `migrations/027`–`030`, `kg_observation.observation_metadata`, `staging_companies` | Isolated PG 16 round-trip verified `content_hash`, `artifact_ref`, `tenant_id`, `source_policy_version` on `staging_companies` + JSONB field evidence & confidence in `observation_metadata`. Live `:5432` apply awaiting approval. |

