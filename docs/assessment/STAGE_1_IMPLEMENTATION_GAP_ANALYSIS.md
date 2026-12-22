# Stage 1 Implementation Gap Analysis — Multi-Source Business Discovery & Collection

- **Project:** DataExtraction
- **Branch / Frozen Baseline:** `feature/data` @ commit `332ff8a`
- **Audit Date:** 2026-12-22
- **Mode:** Strictly read-only, evidence-first code inspection (no code, config, schema, migration, or live DB modified)
- **Overall Stage 1 Verdict:** **`NOT READY FOR FULL STAGE 1 ACCEPTANCE`** — Authorized single-source foundation (`FDIC` + Temporal + Docker PG 16 + SHA-256 staging manifest) is verified, **but production-grade Stage 1 has severe P0 defects across partition expiry, synthetic-data contamination, broken runtime entry points, DLQ/outbox corruption, registry bypasses, anti-bot evasion, and missing raw-artifact persistence.**

---

## 1. Executive Summary

Across the frozen canonical architecture, **47 sources** are registered in `packages/infrastructure/source_registry.py` (`US_SOURCES`: 12, `GOOGLE_MAPS_PLACES`: 1, `OSM_OVERPASS`: 1, `services/discovery` inventory: 20, `config/mexico_sources.yaml`: 13) — **0 are enabled by default (`default_deny`)**.

### Top 10 Urgent Evidence-Backed Blockers (Read First)

1. **Imminent Partition Exhaustion (9 Days Remaining from 2026-12-22):** `kg_observation.observation_metadata` (`migrations/001:348-351`) only has partitions covering `2026-01-01` to `2027-01-01` with **no `DEFAULT` partition**, and `maintain_kg_partitions_activity` has **no cron schedule**. On `2027-01-01`, inserts will fail with `no partition of relation found`.
2. **Active Synthetic Data Contamination:**
   - **7 Mexico connectors** (`sat`, `amcham`, `canacintra`, `cosmos`, `quiminet`, `seccion_amarilla`, `supplier_registry`) call `mexico_directory_data.generate_directory_dataset()` and `return` early before unreachable HTTP code.
   - `packages/scrapers/us_enrichment/pipeline/enhanced_person_enrichment.py` fabricates random names, fake LinkedIn/SEC URLs, fake SMTP `"250 2.1.5 OK"` (score=100), fake salaries, and hardcoded GDPR/CCPA `True` flags — and **is actively imported by** `packages/domain/mdm_golden_record_service.py:37` and `scripts/hydrate_apollo_leads.py:34`.
3. **Broken Primary Entry Points:**
   - `GMapsScraper.scrape()` (`gmaps_scraper.py:138,144,147`) calls nonexistent `orchestrator.run_pipeline()`, nonexistent `db.get_places()`, reads wrong plan key `tasks_total`, and passes `"US-CA"` where `"CA"` is expected.
   - `OsmScraper.scrape()` (`osm_scraper.py:42`) calls nonexistent `collector.collect_state()`.
   - `POST /api/map-extraction/start` (`map_extraction_router.py:439-442`) spawns missing directory `_REPO_ROOT / "Open Map Extraction Engine" / "src" / "osm_state_collector.py"`.
   - `OpenMapConnector.ingest_records()` (`connector.py:217-222`) calls `log_data_source()` missing required `run_id` and `source_type`.
   - `open_data_activities.py:99` calls nonexistent `SamGovClient.fetch_entities_for_naics()`.
4. **Broken Temporal Workflows & Silent Data Loss:**
   - `FederalIngestionWorkflow` (`federal_ingestion_workflow.py:139-145`) passes 1 dict arg to `normalize_batch_activity(source, table)` and targets nonexistent table `federal_raw` (`TypeError` guaranteed).
   - `OpenDataIngestionWorkflow` + all **8** `open_data_activities.py` activities are **unregistered on every worker**, and BLS/BEA/EIA activities **discard fetched HTTP responses** returning `status="SUCCESS"`.
   - `DLQReplayWorkflow` (`dlq_replay_workflow.py:107-119`) reads wrong column names (`source_activity`/`payload` vs `source_name`/`raw_payload`) and maps `"ESCALATED"` → `discard_dead_letter`, **silently discarding every replayed DLQ row**.
   - `GMapsExtractionWorkflow` (`gmaps_extraction_workflow.py:182`) dispatches `check_gmp_budget` to `storage-ops`, where it is **not registered**.
   - Key extraction activities (`run_gmaps_collection`, `run_osm_state_extraction`, `enrich_gleif_lei`, `validate_geo`) swallow exceptions and return `{"status": "FAILED"}`, **defeating Temporal retries**.
5. **Raw Artifact & Outbox Corruption:**
   - `dataextraction_infrastructure.storage.s3_client` is a **1-line stub**. `LocalEvidenceRepository` has **0 callers** outside its own package. `raw_dataextraction.scraper_payloads` has **0 writers**.
   - `kg_ingestion_bridge.py:306-318` computes outbox SHA-256 over a 5-row summary instead of the actual `payload_json`.
   - `replay_pending_lakehouse_uploads` corrupts `list` batch payloads via `str(raw_payload)` (`storage_lakehouse.py:171-182`); `read_raw_observation` (`:423-435`) drops rows `1..N-1` from batch Parquet files; `replay_lakehouse_outbox_activity` has **no schedule or caller**.
6. **Active Anti-Bot Evasion in Google Maps `HttpClient`:** Despite `search.py:17`'s comment, `gmaps_scraper/http.py:15-51,203-251,325-338` still rotates 10 browser UAs, `Accept-Language`, 4 hardcoded `SOCS` cookies, and proxies on 429/503/CAPTCHA, ignoring `ScraperConfig.rotate_identity_on_block`. `orchestrator.py:1519-1525` does not check `_is_blocked_response()`, silently marking blocked tiles `completed` with 0 results.
7. **Security & Compliance Defects:**
   - `fetch_sam_gov.py:212` logs first 20 characters of `SAM_GOV_API_KEY`.
   - `discovery_router.py:116,161,193-194,304-341` has cross-user/workspace IDOR on `/searches` and `/export`.
   - `deep_place_writer.py:30-43` fails **open** when `kg_audit.suppression_lists` is unreachable (opposite of `discovery/suppression.py`).
   - `compliance_manager.py` purge misses `phone`, misses `master_dataextraction.contact_emails`/`staging_companies`/`place_*`, and queries nonexistent columns on `discovery_people`.
   - `gmaps_scraper/web/app.py` exposes **60 unauthenticated FastAPI routes** over local SQLite.
   - `packages/infrastructure/ssrf.py` is unused across all federal/US/MX scrapers; `map_extraction_router.py` skips SSRF check on `fallback_endpoints`; `ai_router.py` skips IP/DNS SSRF check.
8. **SearXNG & Target V2 Discovery Are Scaffolds:** `services/discovery/` has **36/40 files as 1-line stubs**, including `searxng_client.py`. Zero SearXNG container or runtime config exists. `services/freshness/` has **14/17 non-`__init__` modules as 1-line stubs**.
9. **Broken Admin Portal Visibility:** `CommandHeader` API JSON (`orchestration_router.py:696-711`) does not match `apps/admin-portal` TypeScript types; **5 panels** in `orchestration-command-center.tsx` render with zero props (one shows fake Replay/Discard success toasts); `/settings/ai-keys` is a dead link; `pipeline-panel.tsx:317-329` fabricates `"ONLINE"` on error; zero Source Registry management UI exists (`src/features/*/index.ts` are all `export {};`).
10. **Fragmented Persistence & Missing Idempotency:** Writers hit **3 incompatible targets** (`staging_dataextraction.staging_companies`, unqualified `businesses`/`people`, unqualified `companies`). `staging_companies` lacks `UNIQUE(source, external_id)` and `tenant_id`; `staging_people` lacks FK/unique constraints and collides with company IDs (`staging_writer.py:96`); `kg_observation.observation_metadata` lacks a unique constraint so `ON CONFLICT DO NOTHING` never deduplicates.

### Independent Architectural Challenges
- **Do NOT blindly enable `GOOGLE_MAPS_PLACES` or `linkedin` auth:** Active UA/SOCS/proxy rotation (`gmaps_scraper/http.py`) and optional `curl_cffi` Chrome TLS impersonation (`linkedin/client.py:261`) violate anti-bot/ToS compliance boundaries. Fix compliance-first halting before any live authorization.
- **Stop treating `staging_companies` as an immutable raw observation ledger:** `staging_writer.py:64,239`, `gmaps_activities.py`, and `pipeline_activities.py` mutate `raw_payload` in place via JSONB `||` merges. Separate immutable raw bytes + manifest (`LocalEvidenceRepository` / S3 / `raw_dataextraction.scraper_payloads`) from mutable normalized staging rows.
- **Stop building macro-economic time-series connectors as company scrapers:** `bls_client.py`, `bea_client.py`, `eia_client.py`, `census_client.py`, and `usgs_client.py` return aggregate statistics or hydrological monitoring stations — not B2B company records. Reclassify or move them out of Stage 1 company acquisition.
- **Do NOT merge `domain/normalizer.py` and `pipeline/normalizer.py` blindly:** Direct audit proved they serve distinct schemas (domain DTO vs staging DB row). Freeze **one canonical Stage 1 observation schema** first, then consolidate.

---

## 2. Current Stage 1 Architecture & Execution Flow

```mermaid
flowchart TD
    subgraph UI["Admin Portal (Next.js :3001)"]
        MAP_UI["/map-extraction (calls broken OSM start path)"]
        ORCH_UI["/orchestration (header schema mismatch; 5 unwired panels)"]
        PIPE_UI["/pipeline (real Governance + DLQ tabs)"]
        NO_REG["Source Registry UI: MISSING"]
    end

    subgraph API["FastAPI (:8000)"]
        EXT_API["/api/extraction/* (require_source_enabled; missing 'osm' alias)"]
        ORCH_API["/api/orchestration/* (no registry gate)"]
        MAP_API["/api/map-extraction/* (missing 'Open Map Extraction Engine/')"]
        PLC_API["/api/places/* (no registry gate)"]
        DISC_API["/api/v1/discovery/* (cross-user IDOR)"]
    end

    subgraph REG["Control Plane"]
        SR["source_registry.py (47 sources, 0 enabled)"]
        CFG["config_manager.py (6/8 queues; min_quality=15/0.50 drift)"]
    end

    subgraph TEMP["Temporal (Docker :7233)"]
        W1["worker_registry (registry-ingestion-queue, federal-ingestion)"]
        W2["worker_geospatial (geospatial-domain-queue, gmaps-extraction, osm-extraction)"]
        W5["worker_governance (governance-quality-queue, storage-ops)"]
        ORPH["ORPHAN: OpenDataIngestionWorkflow + 8 activities (UNREGISTERED)"]
        BUG1["FederalIngestionWorkflow -> normalize_batch (TypeError + missing federal_raw)"]
        BUG2["GMapsExtractionWorkflow -> check_gmp_budget on storage-ops (MISSING)"]
        BUG3["DLQReplayWorkflow -> wrong columns -> DISCARDS records"]
    end

    subgraph ACQ["Stage 1 Connectors"]
        FED["Federal (6): real HTTP/ZIP, bypass BaseScraper"]
        USE["US Enrichment (19): file-only or broken/unregistered"]
        MX["Mexico: DENUE/SIEM real (disabled); 7 SYNTHETIC early-return"]
        GM["GMaps: tbm=map RPC (active UA/SOCS evasion; broken wrapper)"]
        OSM["OSM Overpass: sequential, runtime DDL, 4 hardcoded mirrors"]
        DISC["Discovery: Brave/Tavily/DDG + CMS + NC DHSR (SearXNG = 1-line stub)"]
    end

    subgraph STOR["Persistence & Raw Storage"]
        STG["staging_dataextraction.staging_companies / staging_people (mutable raw_payload)"]
        BIZ["legacy public.businesses / people (federal_postgres_writer)"]
        SQLITE["local SQLite (data/gmaps.sqlite)"]
        DISK["local disk JSON (OSM raw, exports)"]
        S3["MinIO/S3 lakehouse (GMaps/OSM parsed dicts only; outbox SHA bug)"]
        EV["LocalEvidenceRepository (0 Stage 1 callers)"]
    end

    MAP_UI --> MAP_API
    ORCH_UI --> ORCH_API
    NO_REG -. missing .-> EXT_API
    EXT_API --> SR
    EXT_API --> FED
    EXT_API --> GM
    ORCH_API --> W1
    ORCH_API --> W2
    W1 --> FED
    W1 --> BUG1
    W2 --> GM
    W2 --> OSM
    W2 --> DISC
    W5 --> BUG3
    FED --> STG
    USE --> BIZ
    USE --> DISK
    GM --> SQLITE
    GM --> STG
    GM --> S3
    OSM --> DISK
    OSM --> STG
    OSM --> S3
    DISC --> STG
```

---

## 3. Finalized Architecture vs Actual Implementation (20-Point Scope Matrix)

| # | Scope Area | Finalized Target | Actual Implementation | Status |
|---|---|---|---|---|
| 1 | Multi-source discovery & acquisition | Unified Stage 1 framework | 4 disconnected stacks (`federal`, `us_enrichment`, `mexico`, `google_maps`/`open_map`) + `discovery` | **Partial / Fragmented** |
| 2 | US & Mexico open directories | Authorized real-source connectors | `opendirectories_client.py` hardcoded unvetted Supabase URL, ignores `directory`; 7 MX connectors emit **synthetic data**; only DENUE/CKAN real | **Broken / Synthetic** |
| 3 | Google Maps RPC & authorized access | Compliance-safe RPC, halts on block, registry-gated | `tbm=map` RPC exists; `HttpClient` **still rotates UA/SOCS/proxies**; `orchestrator.py` misses block check; wrapper broken; `default_deny` | **Partial / Non-Compliant** |
| 4 | OSM / Overpass integration | Distributed quadtree + PG checkpoints | Real Overpass POST + timeout quadtree; **sequential only**, `claim_pending_chunks()` unused, runtime DDL, Mexico unreachable from CLI, `OsmScraper.scrape()` broken | **Partial / Broken Wrapper** |
| 5 | API & bulk downloads | Streaming, bounded, hashed downloads | FDIC/ProPublica/SAM/USASpending/SEC tickers/CMS ZIP work; SEC `full` & NCUA ZIP broken/hardcoded; `siem.py` & `base_scraper.py` unbounded RAM | **Partial** |
| 6 | Source registry & central config | Single authoritative runtime registry & config | `source_registry.py` exists (`47` sources, `0` enabled) + `config_manager.py`, **but bypassed** by 9+ connectors, `map_extraction`, `places`, `discovery`; `osm` alias missing; `config_manager` lists 6/8 queues | **Partial** |
| 7 | Geo coverage, categories & discovery | US 50 + MX 32 + unified B2B taxonomy | GMaps `scope.py` covers 50+32; `taxonomy_csv.py` & `state_boundaries.py` **unwired (0 imports)**; OSM CLI excludes MX; Discovery `state_registry.py` is NC-only | **Partial / Unwired** |
| 8 | Pagination, concurrency, rate limiting, checkpoints | Bounded async, token bucket, durable cursor | Inconsistent per module; `BaseScraper` uses `time.sleep` + retries 4xx; `EnterpriseHttpClient` lacks CB; GMaps uses SQLite; OSM runs N+1 JSON rewrites per chunk | **Partial** |
| 9 | Temporal workflows, activities, workers, queues | Deterministic, registered, retried, heartbeated | 8 queues aligned, **but** `OpenDataIngestionWorkflow` unregistered, `FederalIngestionWorkflow` `TypeError`, `DLQReplayWorkflow` discards rows, `check_gmp_budget` wrong queue, swallowed errors kill retries | **Defective** |
| 10 | Raw data collection, storage, provenance | Immutable raw bytes + SHA-256 manifest | Only `collect_osm.py` writes `.manifest.json`; `scraper_payloads` has 0 writers; `LocalEvidenceRepository` has 0 Stage 1 callers; `raw_payload` mutated in place | **Missing / Defective** |
| 11 | Common business observation schema | One versioned contract w/ tenant & provenance | 4 incompatible shapes (`staging_companies`, `enterprise_v2.observations`, `domain/normalizer.py`, `pipeline/normalizer.py`); `contracts/records/canonical_company.json` empty `{}` | **Fragmented** |
| 12 | Data standardization & source idempotency | Unique `(source, external_id)` + `content_hash` | `staging_companies` lacks `UNIQUE(source, external_id)` & `tenant_id`; `staging_people` collides w/ company ID; `observation_metadata` lacks unique index | **Defective** |
| 13 | PostgreSQL schemas, migrations, indexes | Migration-only, partitioned, indexed | **`observation_metadata` partitions expire `2027-01-01`**; `013` index name collision silently skipped; `007` split SQL/Python; `dead_letter_queue` table/view clash; runtime DDL | **Critical Risk** |
| 14 | MinIO/S3 raw artifact storage | Durable S3/MinIO Parquet + manifest | `s3_client.py` = 1-line stub; `storage_lakehouse.py` eager init, outbox SHA mismatch, replay corrupts `list` payloads, read truncates batch Parquet to `[0]`; no schedule for replay | **Defective** |
| 15 | Error handling, retries, recovery, fault tolerance | Raise for retry, DLQ on exhaustion | Zero Stage 1 callers invoke `enqueue_dead_letter`; `get_dlq_stats` has `KeyError: 'count'`; `DLQReplayWorkflow` discards; activities swallow exceptions | **Defective** |
| 16 | Freshness, incremental, reprocessing | Field-level decay + event-driven recrawl | Math exists in `freshness_engine.py`, **but** `services/freshness` has 14/17 stubs; `RevalidationSweepWorkflow` has N+1 loop, swallows errors as `COMPLETED`, passes 5k-dict payloads | **Partial** |
| 17 | Security, access control, governance | Auth, RBAC, SSRF, PII redaction, suppression | Good baseline from `b8b2739`–`332ff8a`, **but** `fetch_sam_gov.py:212` leaks key prefix, `discovery_router` IDOR, `deep_place_writer` fail-open suppression, `compliance_manager` broken purge, unauth `web/app.py` | **Partial / Gaps** |
| 18 | Admin Portal visibility & monitoring | Source registry, runs, checkpoints, DLQ, SLA | `/pipeline` Governance & DLQ work (with fake `"ONLINE"` error fallback); `/orchestration` has broken header contract & 5 unwired panels; Source Registry UI **missing** | **Partial / Broken** |
| 19 | Stage 1 output contracts & Stage 2 handoff | Frozen JSON schemas & `observation_collected` | `contracts/api/openapi.yaml` has `paths: {}`; 9/16 JSON schemas are empty `{}`; `staging_companies` missing required `raw_observation.json` fields | **Missing** |
| 20 | Functional, integration, load & E2E tests | Real isolated PG+Temporal+HTTP coverage | Pure unit tests solid; "E2E" tests use SQLite+fixtures; `tests/integration/temporal/*` & `tests/security/{suppression,tenant_isolation,secret_redaction}` are **1-line stubs**; load tests are 500-row `dry_run` | **Incomplete** |

---

## 4. Source-Wise Implementation Assessment

### 4.1 Federal Registries (`packages/scrapers/federal/`)
- **CMS NPPES (`fetch_cms_npi.py`):** **BULK_DOWNLOAD** (~900MB ZIP); hardcoded `June_2025.zip`/`May_2025.zip` fallbacks (`:49-50`); bypasses `BaseScraper`.
- **FDIC (`fetch_fdic.py`):** **REAL_HTTP** (verified live in Stage 1 Docker acceptance); wrapper drops `limit` (`fdic_scraper.py:25`); line `102` drops `+`-prefixed phones.
- **NCUA (`fetch_fdic.py`):** **BULK_DOWNLOAD / BUG** — hardcoded `call-report-data-2024-Q4.zip` (`:49`); `_upsert()` hardcodes `source="FDIC"` (`:56`).
- **ProPublica 990 (`fetch_propublica.py`):** **REAL_HTTP**; silent `{}` on HTTP errors (`:76-77,87-88`); bypasses `BaseScraper`.
- **SAM.gov (`fetch_sam_gov.py`):** **REAL_HTTP** (skips if no `SAM_GOV_API_KEY`); **logs first 20 chars of API key** (`:212`); marks returned email `VERIFIED` blindly (`:140`).
- **SEC EDGAR (`fetch_sec_edgar.py`):** **REAL_HTTP** for `company_tickers.json`; `full` mode **partial stub** (`form_types` unused, `data.get("officers", [])` nonexistent SEC field, no bulk ZIP download).
- **USASpending (`fetch_usaspending.py`):** **REAL_HTTP**; `_fetch_recipient_detail()` is dead code (`:120-132`).

### 4.2 US Enrichment (`packages/scrapers/us_enrichment/`)
- **Real company APIs (file-only in `ingestion.py`):** `sam_client.py` (broken in Temporal: missing `fetch_entities_for_naics()`), `edgar_client.py`, `propublica990_client.py`, `usaspending_client.py`, `opencorporates_client.py` (never reads env key), `npi_client.py` (unregistered, hardcoded NAICS `621111`), `fcc_uls_client.py` (unregistered, hardcoded NAICS `517311`), `gleif_client.py` (unregistered), `rdap_client.py`, `wikipedia_client.py`.
- **Open Directories (`opendirectories_client.py`):** **Unregistered & broken mapping** — hardcoded third-party Supabase URL (`oclajxwxyxorlfhahoqj.supabase.co`), ignores `directory` param, hardcodes NAICS `621111`, max 100 rows, no pagination.
- **Misclassified macro-series / non-company APIs:** `census_client.py` + duplicate `cbp_client.py` (never reads env key), `bls_client.py`, `bea_client.py`, `eia_client.py`, `usgs_client.py` (maps `siteProperty[0]` to `city`). `openfda_client.py` puts `state` inside `establishment_type` filter (`:74-75`); `datagov_client.py` hits College Scorecard (`state="CA"`).
- **CRITICAL synthetic module:** `pipeline/enhanced_person_enrichment.py` (actively called by `mdm_golden_record_service.py:37`).

### 4.3 Mexico (`packages/scrapers/mexico/` & `config/mexico_sources.yaml`)
- **Real HTTP (disabled):** `denue.py` (API + local CSV bulk, fails closed without `DENUE_API_TOKEN`), `siem.py` (fails closed without `direct_resource_url` — unset in YAML), `collect_osm.py` (clean bounded Overpass CLI w/ SHA-256 manifest, unregistered).
- **Catalog-only / prohibited:** `datos_gob.py` (CKAN catalog mapped awkwardly to companies), `rpc.py` (`prohibited_bulk` stub returning `[]`), plus 7 YAML-only entries (`zenodo_*`, `banxico_sie`, `sepomex`, `companydata`, `syntage`, `knowyourcustomer`).
- **SYNTHETIC / DEAD HTTP (7 connectors):** `sat.py`, `amcham.py`, `canacintra.py`, `cosmos.py`, `quiminet.py`, `seccion_amarilla.py`, `supplier_registry.py` — all call `generate_directory_dataset()` and `return` early, making live HTTP code unreachable.
- **Synthetic person enrichment:** `mexico/pipeline/person_enrichment.py` creates fake `"Representante Legal"` names and marks `.com`/`.mx` emails `VERIFIED`.

### 4.4 Google Maps (`packages/scrapers/google_maps/`)
- **Canonical engine (`src/gmaps_scraper/`):** `tbm=map` RPC (`search.py`, `details.py`), Boq JSON reviews (`reviews.py`), website discovery (`website/discovery.py`) + SSRF-guarded crawler (`website/crawler.py`).
- **Critical defects:** `http.py` still rotates UA/SOCS/proxies; `orchestrator.py` ignores block responses; `GMapsScraper.scrape()` broken; `ContactExtractor.extract_from_html()` returns empty results due to key mismatch; `reviews/scraper.py:55` hardcoded salt fallback; `deep_place_writer.py` fail-open suppression; `taxonomy_csv.py`, `state_boundaries.py`, `fallback_browser.py`, and `postgres_storage.py` all have **0 runtime imports**; legacy `web/app.py` exposes **60 unauthenticated routes**.

### 4.5 OpenStreetMap / Overpass (`packages/scrapers/open_map/`)
- **Real Overpass collector** with 4 mirrors, mirror circuit breaker, timeout quadtree, and raw chunk JSON on local disk.
- **Defects:** `OsmScraper.scrape()` broken; `connector.py:217-222` broken `log_data_source()` call; `osm_overpass.py:706-713` ignores all filters (unbounded global query); sequential only (`claim_pending_chunks()` unused); N+1 `export_to_legacy_json()` on every chunk; dummy 0-byte `osm_checkpoint.sqlite`; `.retry_NNN.json` ignored on resume; Mexico unreachable from CLI; runtime DDL in `src/checkpoint.py:53-101`; duplicate root vs `src/` modules.

### 4.6 Live Discovery & SearXNG (`packages/discovery/` & `services/discovery/`)
- **`packages/discovery/` (real):** Concurrent Stage A/B engine with `local_db`, `cms_care_compare` (3 datasets), `state_registry` (NC DHSR only), `google_maps` (cleanly halts on block, sends 1 hardcoded `SOCS` cookie), `web_search` (**Brave → Tavily → DDG HTML**, NOT SearXNG), `linkedin_public`, `website_crawl` (with `robots.txt`).
- **`services/discovery/` (target V2):** **36/40 Python files are 1-line stubs**, including `searxng_client.py`. Only `domain/policies.py` (`authorize_collection()`), `source_models.py`, `registry.py`, and `public.py` have real code — and **none** are wired into active runtime.

### 4.7 Jobs / ATS & LinkedIn
- **`jobs/ats_job_scraper.py`:** Real Greenhouse & Lever HTTP; Ashby unimplemented; Chrome UA spoofing; writes directly to `master_dataextraction.*` bypassing staging; unregistered.
- **`linkedin/*`:** Public client has token bucket + breaker; authenticated Voyager client gated by `LINKEDIN_AUTH_ENABLED=true` + Key Vault, skips breaker/rate-limit in `get_authenticated()` (`:240-288`), optional `curl_cffi` Chrome TLS impersonation (`:261`); unregistered.

---

## 5. Connector-Wise Capability Matrix (Condensed Summary)

| Group | `BaseScraper` | Timeout / Retry / CB | Rate Limit | Pagination | Checkpoint | Raw SHA-256 | Registry Gate | Target Table |
|---|---|---|---|---|---|---|---|---|
| **Federal (6)** | Facade only (bypassed) | `EnterpriseHttpClient` / Yes / No CB | Yes + sleeps | Partial (SEC/CMS none) | ZIP cache / in-memory set | **No** | `extraction_router` only | `staging_companies` / `staging_people` |
| **US Enrichment (19)** | No | `requests` (+Botasaurus) / Mostly no retry / No CB | `sleep(1/rps)` | Partial (`<=100` on NPI/FCC/OD/DataGov) | Botasaurus cache only | **No** (`raw_hash=None`) | Partial (6 unregistered) | Files or legacy `businesses`/`people` |
| **Mexico Real (DENUE/SIEM/OSM)** | No | `mexico.utils.HttpClient` / 3 retries / No CB | None (except OSM 1.2s) | DENUE only | Local raw files only | **Yes** (`raw_storage` / `.manifest.json`) | `mexico_sources.yaml` (OSM unregistered) | Files only (no PG writer) |
| **Mexico Synthetic (7)** | No | Dead HTTP (early return) | None | None | None | Fake hash of synthetic data | 6 unregistered | Files only |
| **GMaps (`src/gmaps_scraper`)** | Wrapper only (broken) | `HttpClient` / retries + **rotation** | Mutex spacing | `!8i{offset}`, max 3 pages/tile | SQLite (primary) + PG best-effort / PG reviews | **No** (PlaceStub JSON only) | Wrapper only (bypassed in deep/reviews) | SQLite + `staging_*` + `locations` |
| **OSM (`open_map`)** | No | `requests` / mirror CB | `1.2s` + 429 cooldown | Spatial + timeout quadtree | PG + JSON + dummy SQLite | Local JSON only (no S3 key) | **No** | `osm_chunks`/`osm_progress` + `staging_*` |
| **Discovery (`packages/discovery`)** | No | `httpx` / coalesced cache | `AsyncTokenBucket` | GMaps 2 rounds, CMS 400 max | Single-tx per search | **No** | Env kill-switch only | `discovery_dataextraction.*` |
| **ATS Jobs / LinkedIn** | No | `aiohttp`/`httpx` / LinkedIn CB only | LinkedIn public only | None | None | **No** | **No** | `master_*` (ATS) / caller (LI) |

---

## 6. Database Schema & Persistence Assessment

- **Partition cliff (`2027-01-01`):** `kg_observation.observation_metadata` (`001:348-351`) ends `2027-01-01` with **no `DEFAULT` partition**. `raw.scraper_payloads` (`006:282-286`) ends `2027-04-01` with **no `DEFAULT` partition** and is unmanaged by `partition_manager.py`.
- **Silent index collision:** `006:152` and `013:89` share the name `idx_osm_chunks_claim`, so `013`'s composite index is skipped via `IF NOT EXISTS`.
- **Migration 007 SQL/Python split:** `007_schema_layer_standardization.sql` only creates schemas/`search_path`; table relocation lives only in `apply_007_migration.py`.
- **`dead_letter_queue` conflict:** `bootstrap_db.sql:183` creates a base table in `public`, while `011:28` creates a view in `public`. `drain_fallback_to_db` uses unqualified `dead_letter_queue`.
- **Missing uniqueness / idempotency:**
  - `staging_companies`: no `UNIQUE(source, external_id)`, no `tenant_id`, no `content_hash`, nullable `source`, `staging_writer.py:32` ID fallback collides rows.
  - `staging_people`: no FK, no unique constraint, `staging_writer.py:96` collides with company IDs.
  - `staging_writer.py:242-248`: no in-batch dedup (duplicate IDs fail `ON CONFLICT DO UPDATE`).
  - `kg_observation.observation_metadata`: no unique constraint on `(source_name, source_record_id, payload_hash_sha256)`, so `ON CONFLICT DO NOTHING` is a no-op.
  - `us_leads`/`mexico_leads` (`004:9-52`): zero unique constraints.
  - `enterprise_v2.observations` (`024:4-19`): drops `contact_email` on write; `companies.domain` is `NOT NULL` despite nullable model type.
- **Runtime DDL drift:** `pipeline_activities.py:38-55,110-115,203-212` and `open_map/src/checkpoint.py:53-101` run `ALTER TABLE` / `CREATE TABLE IF NOT EXISTS` at runtime.
- **Raw immutability violated:** `raw_payload` mutated via JSONB `||` in `staging_writer.py`, `gmaps_activities.py`, and `pipeline_activities.py`.
- **Two distinct normalizers:** `domain/normalizer.py` (domain DTO + 8 classifiers) vs `pipeline/normalizer.py` (staging DB row across 13 sources).

---

## 7. Temporal Orchestration Assessment

- **Working & registered:** `worker_registry`, `worker_geospatial`, `worker_governance`, `worker_executive` cover the 8 active queues (`config/workers.yaml` == `packages/temporal/config.py`).
- **Concrete orchestration defects:**
  1. `OpenDataIngestionWorkflow` + 8 `open_data_activities` → **0/9 registered on any worker**.
  2. `FederalIngestionWorkflow` (`:139-145`) → **guaranteed `TypeError`** + missing `federal_raw` table + unrecognized source names.
  3. `GMapsExtractionWorkflow` (`:182`) → `check_gmp_budget` dispatched to `storage-ops` (unregistered there).
  4. `DLQReplayWorkflow` (`:107-119`) → wrong column names → maps `"ESCALATED"` → `discard_dead_letter`.
  5. Child workflow ID truncation to 8 chars (`gmaps_extraction_workflow.py:125`, `osm_state_workflow.py:134`) → collisions on scheduled runs.
  6. `config_manager.py:449-468` lists only 6/8 queues; `config/schedules.yaml` omits `Agent1`, `Agent2`, `MasterOrchestrator`, `replay_lakehouse_outbox_activity`, and `maintain_kg_partitions_activity`.
  7. Exception swallowing in `gmaps_activities`, `osm_activities`, `federal_activities` (`enrich_gleif_lei`), and `pipeline_activities` (`validate_geo`) defeats Temporal retries.
  8. Missing `heartbeat_timeout` on `Agent1RegistryWorkflow` (4h blind spot) and `validate_geo` (1h blind spot); missing loop heartbeats in `run_gmaps_services_activity`.
  9. Non-deterministic `datetime.now()` fallbacks in `w1_registry_workflow.py:57-64` and `w2_geospatial_workflow.py:203-207`.
  10. `RevalidationSweepWorkflow` passes up to 5,000 full dicts in workflow history and swallows errors as `COMPLETED`.

---

## 8. Integration Gaps & Architectural Mismatches

- **Admin Portal ↔ Backend:** `orchestration_router.py:696-711` flat JSON breaks `CommandHeader` nested TS types; 5 panels in `orchestration-command-center.tsx` receive zero props (and `DLQErrorIsolationCenter` fakes success toasts); `pipeline-panel.tsx:317-329` fabricates `"ONLINE"` on error; `extracted-data-viewer.tsx:340` falls back to `"265,365"`; `stats_router.py:323` falls back to `210450`; `/settings/ai-keys` is a 404 link; **no Source Registry management UI**.
- **Broken backend paths:** `map_extraction_router.py:439-442` references missing `Open Map Extraction Engine/`; `open_map/connector.py:25` references it too; `extraction_router.py` returns `202` while running synchronously and lacks `"osm"` in `SOURCE_ALIASES`; `governance_router.py` defaults to `15 / 0.50` while displaying `80 / 0.85`.
- **Unwired completed helpers:** `taxonomy_csv.py`, `state_boundaries.py`, `LocalEvidenceRepository`, `services/discovery/domain/policies.py:authorize_collection()`, and `EnterpriseGMapsStorage` all have **0 active callers**.
- **Cross-package coupling:** `SafeWebsiteCrawler` and `WebsiteExtractor` remain inside `packages/scrapers/google_maps/src/gmaps_scraper/website/` and are imported by `api`, `discovery`, and `temporal`. `sys.path` mutation occurs across 10+ scraper/activity files.
- **Empty contracts:** `contracts/api/openapi.yaml` (`paths: {}`) and **9/16** JSON schemas in `contracts/` are empty `{}`.

---

## 9. Security & Data Governance Assessment

- **Strengths:** Fail-closed `AUTH_REQUIRED=true`, default-deny `source_registry.py`, `packages/infrastructure/ssrf.py`, `log_redaction.py` for API tokens/JWTs/URLs, no `verify=False` TLS disables found in audited scrapers, `discovery/robots.py` fail-closed on 5xx, `collect_osm.py` bounded + SHA-256 + ODbL 1.0.
- **Critical/High Gaps:**
  - `fetch_sam_gov.py:212` leaks `SAM_GOV_API_KEY[:20]` to logs; dry-run prints leak PII.
  - `log_redaction.py` does not redact PII (emails, phones, EIN/RFC).
  - `discovery_router.py` cross-user/workspace IDOR on `/searches` & `/export`.
  - `stats_router.py:328` (`PATCH /workspace`) & `compliance_router.py` (`/opt-out`, `/status/{id}`) missing `require_admin`.
  - `map_extraction_router.py:203-206` skips SSRF check on `fallback_endpoints`; `ai_router.py:508-515` lacks DNS/IP SSRF check; scrapers do not call `is_safe_url()`.
  - `AuditTrailMiddleware` misses `/api/extraction`, `/api/orchestration`, `/api/map-extraction`, `/api/places`, `/api/dlq`, `/api/governance`, `/api/v1/discovery`, `/api/v1/secrets`, `/api/settings/*`; trusts spoofable `X-Forwarded-For` (as does `RateLimitMiddleware`, which also fails open on Redis error).
  - `deep_place_writer.py:30-43` fails **open** on suppression DB error; `places_router.py` skips suppression checks.
  - `compliance_manager.py` purge omits `phone`, omits `master_dataextraction.contact_emails`/`staging_companies`/`place_*`, and queries nonexistent columns on `discovery_people`.
  - Unauthenticated `gmaps_scraper/web/app.py` (60 routes) & hardcoded reviewer hash salt fallback (`reviews/scraper.py:55`).
  - Active anti-bot evasion (`gmaps_scraper/http.py` UA/SOCS/proxy rotation; `linkedin/client.py` `curl_cffi` Chrome impersonation); zero `robots.txt` checks outside `discovery/sources/website_crawl.py`.
  - `auth_router.py`: single-admin env-var auth, `/me` re-mints JWT, stateless logout, `localStorage` token storage.

---

## 10. Scalability & Reliability Assessment

- **Memory:** `federal_activities.py:124-150` buffers unbounded subprocess stdout/stderr; `siem.py:49` & `base_scraper.py:184` buffer unbounded responses; `run_gmaps_export_activity` loads full `staging_companies` via `SELECT *` into pandas; `bulk_converter.py` uses `pd.read_excel()` instead of streaming.
- **Database contention:** `db_connector.py` uses sync `ThreadedConnectionPool` with `time.sleep()` inside `async def` activities + `SELECT 1` on every borrow; `staging_writer.py` sends entire batches as a single `execute_values(..., page_size=len(rows))`; `apply_freshness_decay_activity` runs N+1 per-row `UPDATE`s; `osm_state_collector.py` runs N+1 `export_to_legacy_json()` on every chunk.
- **Temporal payload / recovery:** `RevalidationSweepWorkflow` passes 5,000 full dicts in workflow history; SQLite `data/gmaps.sqlite` blocks multi-worker horizontal scaling; `_db_lock` is per-instance (unsafe across processes).
- **Concurrency bugs:** `HttpClient` mutates shared `Cookie` header unsafely; `robots.py` `_CACHE` dict has no eviction cap; `discovery/suppression.py:97` mutates `_ACTIVE_HASHES` outside lock.

---

## 11. Missing Capabilities & Technical Debt

- **Missing Stage 1 core:** Real MinIO/S3 raw-byte artifact persistence (`s3_client.py` stub, `scraper_payloads` 0 writers), unified immutable `observation_hash` / `artifact_ref` / `source_policy_version` handoff to Stage 2, SearXNG client + container (`searxng_client.py` 1-line stub), durable cursor checkpointing for Federal/US/MX APIs, Source Registry Admin UI, full Stage 1 JSON contracts (`openapi.yaml` + 9 empty schemas), real Temporal/PG/HTTP E2E & 100k load tests.
- **Debt to remove/consolidate:** 1-line stub scaffolds in `services/discovery` (36) and `services/freshness` (14), duplicate `open_map/*` vs `open_map/src/*`, duplicate `cbp_client.py`, dead Botasaurus branches, unused `gmaps_scraper/web/app.py`, dead `_run_direct_saga` in `orchestration_router.py`.

---

## 12. Prioritized Pending Tasks & Realistic Effort Estimates

| Priority | ID | Task | Dependencies | Est. Effort (days) |
|---|---|---|---|---|
| **Critical** | S1-01 | Add `2027+` + `DEFAULT` partitions to `kg_observation.observation_metadata` & `raw_dataextraction.scraper_payloads`; extend `partition_manager.py` & schedule `maintain_kg_partitions_activity` | DB backup + owner sign-off (before `2027-01-01`) | 1.0 |
| **Critical** | S1-02 | Remove/quarantine synthetic generators (`enhanced_person_enrichment.py` runtime calls, 7 MX connectors' early-return generators, `mexico/pipeline/person_enrichment.py` fake `VERIFIED`) | None | 2.5–3.5 |
| **Critical** | S1-03 | Fix `fetch_sam_gov.py:212` API key prefix leak, dry-run PII prints, `discovery_router.py` IDOR, `deep_place_writer.py` fail-open suppression, `reviews/scraper.py` hardcoded salt, `compliance_manager.py` purge bugs | None | 2.0–2.5 |
| **Critical** | S1-04 | Fix broken Temporal & DLQ contracts: `FederalIngestionWorkflow` args/`federal_raw`/source names, `GMapsExtractionWorkflow` `storage-ops` queue, `DLQReplayWorkflow` columns/`ESCALATED` discard bug, `get_dlq_stats` `KeyError: 'count'`, child ID truncation | None | 2.0–3.0 |
| **Critical** | S1-05 | Fix raw-artifact & outbox integrity: `kg_ingestion_bridge.py` SHA-256 over actual payload, `list` replay corruption, `read_raw_observation` `[0]` truncation, schedule `replay_lakehouse_outbox_activity`, wire `LocalEvidenceRepository` / S3 client | MinIO image for live test | 3.0–4.0 |
| **Critical** | S1-06 | Remove GMaps `HttpClient` UA/SOCS/proxy rotation (halt cleanly on block, honor `rotate_identity_on_block=False`); check `_is_blocked_response()` in `orchestrator.py`; enforce `require_source_enabled()` across `deep_runner`, `reviews`, `open_map`, `discovery/google_maps`, `open_data_activities` | None | 2.0–3.0 |
| **High** | S1-07 | Fix broken entry points: `GMapsScraper.scrape()`, `OsmScraper.scrape()`, `map_extraction_router.py:439` OSM path, `OpenMapConnector.ingest_records()`, `open_data_activities.py:99`, `ContactExtractor.extract_from_html()`, add `"osm"` to `SOURCE_ALIASES` | S1-06 | 2.0–3.0 |
| **High** | S1-08 | Freeze canonical Stage 1 observation contract & JSON schemas (`contracts/records/raw_observation.json`, `canonical_company.json`, `observation_collected.json`, `openapi.yaml`); reconcile `domain/normalizer` vs `pipeline/normalizer`; add `UNIQUE(source, external_id)` + `tenant_id` + `content_hash` migrations; fix `staging_people` ID collision, `observation_metadata` unique index, `013` index collision, `dead_letter_queue` clash | Migration approval | 5.0–7.0 |
| **High** | S1-09 | Migrate `federal_postgres_writer.py` (and `open_data_activities`) from `businesses`/`people` to `staging_dataextraction` (either register `OpenDataIngestionWorkflow` + persist BLS/BEA/EIA or decommission macro series); move `ats_job_scraper` to staging | S1-08 | 2.5–3.5 |
| **High** | S1-10 | Stop swallowing exceptions in extraction activities so Temporal retries fire; add `heartbeat_timeout` on `Agent1` & `validate_geo`; add loop heartbeats in `run_gmaps_services`; wire `enqueue_dead_letter` on Stage 1 exhaustion; fix `RevalidationSweepWorkflow` payload & N+1 updates | S1-04 | 2.5–3.5 |
| **High** | S1-11 | Fix Admin Portal ↔ API contract (`CommandHeader`, wire or remove 5 zero-prop panels, remove fake `"ONLINE"`/`"265,365"`/`210450` fallbacks, fix `/settings/ai-keys` 404, add Source Registry management UI, expand `AUDITED_PREFIXES`) | S1-07 | 4.0–6.0 |
| **Medium** | S1-12 | Harden shared HTTP/scraper base (`BaseScraper` token bucket, 4xx non-retry, HTTP-date `Retry-After`, `is_safe_url()` SSRF, byte caps, `robots.txt`); add CB to `EnterpriseHttpClient`; unify `config_manager` (8 queues, `80/0.85` thresholds); fix connector bugs (NCUA tag, FDIC `+` phone & `limit`, openFDA state, USGS city, OpenDirs, NPI/FCC NAICS, SIC shadowing, `cbp`/`opencorporates` env keys) | None | 5.0–7.0 |
| **Medium** | S1-13 | Consolidate `open_map/*` vs `open_map/src/*`, remove runtime DDL & dummy `.sqlite`, fix `.retry_NNN.json` resume & N+1 JSON export, enable Mexico in CLI, migrate GMaps off SQLite to PG `EnterpriseGMapsStorage` (or Temporal-managed PG) | S1-08 | 6.0–9.0 |
| **Medium** | S1-14 | Implement SearXNG container + `services/discovery` real `searxng_client.py`, `query_generator.py`, evidence capture, checkpoint resume, persistence wired to `authorize_collection()` | Docker SearXNG image | 10.0–15.0 |
| **Medium** | S1-15 | Wire `taxonomy_csv.py` & `state_boundaries.py`; extract `SafeWebsiteCrawler`/`WebsiteExtractor` out of `gmaps_scraper/website/`; retire or secure unauthenticated `gmaps_scraper/web/app.py`; implement durable PG cursor checkpointing & full pagination for Federal/US/MX APIs | S1-07, S1-13 | 5.0–8.0 |
| **Low** | S1-16 | Replace 1-line stub test files (`tests/integration/temporal/*`, `tests/security/*`); move live-DB tests out of `tests/unit/`; fix stale `test_phase1_orchestration_api.py` & Playwright mocks; build real PG+Temporal+HTTP E2E & load tests | S1-04..S1-11 | 5.0–8.0 |
| **Low** | S1-17 | Remove dead `_run_direct_saga`, duplicate `cbp_client.py`, unused Botasaurus branches, hardcoded `.internal`/`gmail.com` defaults; add PII redaction to `log_redaction.py`; make `RateLimitMiddleware` respect trusted proxies | None | 2.0–3.0 |

**Total Realistic Effort:**
- **Stage 1 Stabilization Core (Critical + High, S1-01..S1-11):** **~28–39 person-days**
- **Full Stage 1 Target (incl. Medium/Low + SearXNG + PG unification, S1-01..S1-17):** **~56–81 person-days**

---

## 13. Recommended Implementation Sequence

1. **Wave 0 (Immediate / Pre-2027-01-01, ~3–4 days):** `S1-01` (partition cliff), `S1-03` (key leak, IDOR, fail-open suppression, compliance purge), `S1-02` (kill synthetic generators).
2. **Wave 1 (Correctness & Compliance, ~6–8 days):** `S1-04` (Temporal/DLQ contracts), `S1-05` (raw artifact/outbox integrity + MinIO), `S1-06` (halt-on-block compliance + registry gates), `S1-07` (broken entry points + `"osm"` alias).
3. **Wave 2 (Canonical Contract & Persistence, ~8–11 days):** `S1-08` (freeze Stage 1 observation schema + unique/idempotency migrations), `S1-09` (retire legacy `businesses`/`people` writes), `S1-10` (Temporal retries/heartbeats/DLQ/revalidation).
4. **Wave 3 (Operations, HTTP Base & Admin UI, ~9–13 days):** `S1-11` (Admin Portal real telemetry & Source Registry UI), `S1-12` (hardened shared HTTP base & connector bug fixes).
5. **Wave 4 (Scale, SearXNG & Full Qualification, ~26–40 days):** `S1-13` (OpenMap/GMaps PG unification), `S1-14` (SearXNG + `services/discovery`), `S1-15` (taxonomy/boundaries/website extraction/cursors), `S1-16` & `S1-17` (real E2E/load tests & cleanup).

---

## 14. Stage 1 Acceptance Criteria (Exit Gates)

Stage 1 is complete **only** when every gate below passes with verifiable evidence:
1. `kg_observation.observation_metadata` and `raw_dataextraction.scraper_payloads` have `2027+` + `DEFAULT` partitions managed on a verified Temporal cron schedule.
2. **Zero** synthetic data generators reachable from runtime connectors or enrichment pipelines; every disabled/unapproved source fails closed (`SourceNotEnabledError`).
3. **Zero** anti-bot evasion (no UA/SOCS/proxy rotation or TLS impersonation) on blocked responses; all connectors halt cleanly, respect `robots.txt`, enforce SSRF/byte caps, and never leak keys/PII to logs.
4. Every Stage 1 Temporal workflow and activity is registered, heartbeated, raises retryable errors, routes to valid queues, uses collision-free child IDs, and routes exhausted failures to a working `DLQReplayWorkflow`.
5. Raw response bytes + SHA-256 `EvidenceManifest` are durably persisted to MinIO/S3 (with verified outbox replay matching exact payload SHA-256) before/alongside canonical observation inserts — **zero** mutation of `raw_payload`.
6. Single frozen `raw_observation.json` / `observation_collected.json` contract implemented across Stage 1 writers with `tenant_id`, `source_id`, `external_id`, `content_hash`, `artifact_ref`, `source_policy_version`, `collected_at`, and DB-enforced unique constraints (no legacy `businesses`/`people`/`companies` writes).
7. At least **2 authorized real sources** (e.g., FDIC + SEC EDGAR tickers, or FDIC + DENUE w/ token + authorized Overpass bbox) pass full isolated Docker PG 16 + Temporal + MinIO E2E tests covering collection, standardization, raw artifact verification, retry recovery, idempotency, DLQ routing, and Stage 2 handoff.
8. Admin Portal displays live Source Registry status, run triggers, progress, checkpoints, freshness SLA, and DLQ actions matching actual FastAPI schemas with zero fake fallbacks.
9. `validate_local_ready.py`, real Temporal replay/retry tests, security tests (`suppression`, `tenant_isolation`, `secret_redaction`), and API-UI contract tests all pass on clean CI databases.

---

## 15. Evidence-Based Completion Assessment

| Stage 1 Domain | Honest State | Basis |
|---|---|---|
| Architecture & Source Registry Gate | **Partially Complete** | Unified `source_registry.py` (47 sources, 0 enabled) & clean `packages/` core exist; bypassed by several routers/connectors. |
| Authorized Federal Connectors | **Partially Complete** | Real HTTP/ZIP works for FDIC/ProPublica/SAM/USASpending/SEC tickers/CMS; bypass `BaseScraper`, no raw SHA-256, SEC `full` & NCUA bugs, SAM key leak. |
| US Enrichment & Mexico Connectors | **Incomplete / Contaminated** | File-only pipelines, legacy `businesses` writer, broken OpenDirs/openFDA/USGS, **7 synthetic MX connectors**, synthetic `enhanced_person_enrichment.py`. |
| Google Maps & OpenStreetMap | **Partially Complete / Non-Compliant** | Real RPC & Overpass logic exists; broken wrappers, active UA/SOCS evasion, SQLite coupling, sequential OSM, duplicate modules, unauth `web/app.py`. |
| SearXNG & V2 Discovery | **Scaffold Only (~10%)** | `services/discovery/` has 36/40 1-line stubs including `searxng_client.py`; no SearXNG container. |

---

## 16. Implementation Progress Log (Branch `feature/data`, Post-`332ff8a`)

| Commit | Gap IDs | Summary of Verified Changes | Status |
|---|---|---|---|
| `e0f4e76` | — | Committed `STAGE_1_IMPLEMENTATION_GAP_ANALYSIS.md` and `EXTERNAL_ROSHAN_REPO_COMPARISON.md` | **PASS** |
| `dbbb996` | S1-01 | Added `027_partition_lifecycle_2027.sql` (2027–2028 + `DEFAULT` partitions for `observation_metadata` & `scraper_payloads`), extended `partition_manager.py` (with missing-table transaction-abort fix), scheduled `monthly-kg-partition-maintenance` in `config/schedules.yaml` | **PASS** (isolated PG 16; live `:5432` awaiting approval) |
| `7c57545` | S1-02 | Removed `generate_directory_dataset` early returns from 7 MX connectors; guarded synthetic generators behind `DATAEXTRACTION_ALLOW_TEST_FIXTURES=true`; removed `EnhancedUSPersonEnrichmentEngine` & fake domain derivation from `mdm_golden_record_service.py`; removed fabricated `"Representante Legal"` & `.com/.mx` `VERIFIED` email claims in `mexico/pipeline/person_enrichment.py` | **PASS** |
| `da33ba9` | S1-03 | Redacted `SAM_GOV_API_KEY[:20]` & blind `VERIFIED` email in `fetch_sam_gov.py`; fail-closed `Suppressor.load()` in `deep_place_writer.py`; removed hardcoded reviewer salt fallback; added `_enforce_search_ownership()` IDOR guard & non-admin `requested_by` filter in `discovery_router.py`; fixed `discovery_people` column & added `phone`, `master_dataextraction.contact_emails`, `staging_companies`, and `place_contacts` purge in `compliance_manager.py` | **PASS** |
| `ee2eeca` | S1-04/05/06 | Fixed `gmaps_extraction_workflow.py` (`batch_id` collision, `check_gmp_budget` queue), `dlq_replay_workflow.py` (column fallback), `storage_activities.py` (stop discarding `ESCALATED`), `federal_ingestion_workflow.py` (`normalize_batch` args), `kg_ingestion_bridge.py` (full-payload SHA-256), `storage_lakehouse.py` (`list` JSON serialization & multi-row Parquet `records`), `gmaps_scraper/http.py` (compliance-first halt-on-block), synced `configuration/schedules.yaml` | **PARTIAL** (unregistered `OpenDataIngestionWorkflow` & `heartbeat_timeout` updates remain) |
| `d3fa63a` | GMaps P0 | Added canonical `028_gmaps_p0_reliability.sql` (`gmaps_search_pages`, `gmaps_run_budgets`, `gmaps_business_reservations`, `gmaps_csv_export_ledger`) in `raw_dataextraction` (no Alembic, no parallel schema) | **PASS** (isolated PG 16) |
| `ad38380` | S1-06/07/08 + P0 Ledger | Fixed `osm` aliases (`source_registry.py`), `GMapsScraper.scrape()`, `OsmScraper.scrape()`, `OpenMapConnector.ingest_records()` + `_ENGINE_DIR`, `map_extraction_router.py` path, `orchestrator.py` block check; added `p0_ledger.py` wired to migration `028`; populated `contracts/records/raw_observation.json`; added `029_stage1_idempotency_constraints.sql`; added `docs/database/LIVE_MIGRATION_PLAN_027_028_029.md`; added repo tests `test_wave0_and_stage1_fixes.py` & `test_stage1_migrations_isolated.py` | **PASS** (isolated PG 16 + unit/arch/DLQ) |
| `65fb9a1` | S1-04/08/10/12/17 + P0 Runtime | Wired `gmaps_p0_ledger` (`record_search_page` + gated `reserve_business`) into `PipelineOrchestrator`; added `packages/infrastructure/raw_observation.py` contract builder/validator; fixed `staging_writer.py` in-batch dedup & `staging_people` ID collision; fixed `dead_letter_queue.py` `get_dlq_stats` `KeyError: 'count'`; fixed `osm_state_workflow.py` 8-char child ID truncation; exposed all 8 queues in `config_manager.get_temporal_queues()`; fixed `fetch_fdic.py` `+`-prefixed phone wiping & `fdic_scraper.py` `limit` forwarding; added `redact_pii()` in `log_redaction.py`; expanded unit tests (`49 passed`) | **PASS** (unit/arch/DLQ/isolated PG 16) |
| `9ffbc2c` | Stage 1 + Stage 2 Selective Integration | Inspected remaining 5 Roshan reference files; removed dead `_UA_POOL`/`_LANG_POOL`/`_SOCS_POOL` & set `rotate_identity_on_block=False` in `gmaps_scraper/{config,http}.py`; added `BlockedAccessError`, `GoogleMapsParseError`, `unwrap_google_redirect_url()`, and `parse_search_rpc_strict()` in `search.py`; added `non_retryable_error_types` to `GMAPS_RETRY`; fixed Stage 2 bugs: `PageResponse(..., headers=...)`, `ContactExtractor` keys, `deep_intelligence.get_place_reviews()` random fallback & `urllib` SSRF bypass, `WebsiteDiscoverer` `follow_redirects=False` + SSRF, Agent 8 bounded streaming body read; integrated hardened `SearXNGClient` (replacing 1-line stub), `industry_taxonomy.py` (no silent `541990` fallback), and `confidence.py` | **PASS** (`59 passed in 10.33s`) |
| `595c1d7` | Stage 1 + Stage 2 Runtime Wiring | Wired `parse_search_rpc_strict()` into `PipelineOrchestrator` (halts on `BlockedAccessError`, raises `GoogleMapsParseError`, persists exact `pagination_status` in `gmaps_p0_ledger`); fixed `fetch_fdic.py` NCUA `source="NCUA"` tag; wired `get_robots()` (RFC 9309 fail-closed) into Agent 8 `run_website_crawl_and_enrichment_activity` (closing the 7th Stage 2 defect); added optional Pydantic `response_model` JSON-Schema enforcement to `OllamaClient.generate_structured()` while preserving pooling, semaphore, and 3-state circuit breaker | **PASS** (`63 passed`) |
| `b344cd0` | Stage 1 + Stage 2 Hardening & SearXNG Wiring | Fixed `openfda_client.py` (`registration.state_code`), `usgs_client.py` (`cityName` property), added `GoogleMapsRawStore` (path-traversal-guarded raw-first JSONL), added `GMapsP0Ledger.reserve_business_idempotent()`, implemented `query_generator.py` (`generate_discovery_queries()`), fixed missing `logger` & wired `SearXNGClient` into `WebsiteDiscoverer`, added hardened `infra/searxng/settings.yml` (`limiter: true`, env-injected secret) | **PASS** (`67 passed in 10.07s`) |
| *(pending commit)* | Active Runtime Wiring & SearXNG Compose | Wired `GoogleMapsRawStore.persist_raw_payload()` **before** `parse_search_rpc_strict()` and switched `PipelineOrchestrator` to `reserve_business_idempotent()`; wired `classify_industry_taxonomy()` & `score_enriched_profile()` into Agent 8 `run_website_crawl_and_enrichment_activity()`; added `build_default_website_discoverer()` factory; added pinned `searxng` service (`SEARXNG_SECRET`, healthcheck, `settings.yml:ro`) + `SEARXNG_BASE_URL` on `worker-website-intelligence` in `infra/docker-compose.yml` | **PASS** (`68 passed`) |

### Remaining Genuine Blockers / Deferred Items
- **Live `:5432` DB application of migrations `027`, `028`, `029`** — requires explicit owner approval + fresh `pg_dump` backup (`027` is urgent before `2027-01-01`).
- **Previously persisted synthetic records in live DB** — read-only investigation & cleanup requires separate approval.
- **MinIO/S3 live container verification** — MinIO container not currently running in local Docker stack.
- **Remaining S1-09..S1-17 items** — `OpenDataIngestionWorkflow` registration/retirement, `federal_postgres_writer.py` migration off legacy `businesses`/`people`, Admin Portal `CommandHeader` & Source Registry UI (`S1-11`), SearXNG container & Stage 2 selective integration (post Stage 1 acceptance)./discovery` is 36/40 1-line stubs; `searxng_client.py` unimplemented; no container. |
| Temporal Orchestration & DLQ | **Defective** | Core 8-queue topology works (FDIC E2E verified), but `FederalIngestion`, `OpenDataIngestion`, `GMapsExtraction` budget, and `DLQReplay` are broken. |
| Raw Artifact / Lakehouse Storage | **Defective** | `s3_client.py` stub, `LocalEvidenceRepository` unused, outbox SHA mismatch + replay corruption + read truncation. |
| DB Schema & Observation Contract | **At Risk** | `2027-01-01` partition cliff, missing unique/idempotency/tenant constraints, mutable `raw_payload`, 2 normalizers, empty `contracts/`. |
| Admin Portal & APIs | **Partially Complete** | `/pipeline` Governance & DLQ mostly real; `/orchestration` header broken & 5 unwired panels; broken OSM start path; no Source Registry UI. |
| Automated Testing | **Insufficient** | Pure unit & FDIC smoke tests verified; real Temporal/security/PG/load E2E suites are stubs, mocked, or live-DB coupled. |
